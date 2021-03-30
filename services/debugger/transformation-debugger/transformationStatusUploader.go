package transformationdebugger

import (
	"encoding/json"
	"fmt"
	"sync"

	"github.com/rudderlabs/rudder-server/config"
	backendconfig "github.com/rudderlabs/rudder-server/config/backend-config"
	"github.com/rudderlabs/rudder-server/rruntime"
	"github.com/rudderlabs/rudder-server/services/debugger"
	"github.com/rudderlabs/rudder-server/utils"
	"github.com/rudderlabs/rudder-server/utils/logger"
	"github.com/rudderlabs/rudder-server/utils/misc"
)

//TransformStatusT is a structure to hold transformation status
type TransformStatusT struct {
	TransformationID string                 `json:"transformationId"`
	SourceID         string                 `json:"sourceId"`
	DestinationID    string                 `json:"destinationId"`
	EventBefore      map[string]interface{} `json:"eventBefore"`
	EventAfter       map[string]interface{} `json:"eventAfter"`
	IsError          bool                   `json:"error"`
}

type UploadT struct {
	Payload []interface{} `json:"payload"`
}

var uploader *debugger.Uploader

var (
	configBackendURL             string
	disableTransformationUploads bool
	pkgLogger                    logger.LoggerI
)

var uploadEnabledTransformations map[string]bool
var configSubscriberLock sync.RWMutex

func init() {
	loadConfig()
	pkgLogger = logger.NewLogger().Child("debugger").Child("source-debugger")
}

func loadConfig() {
	configBackendURL = config.GetEnv("CONFIG_BACKEND_URL", "https://api.rudderlabs.com")
	disableTransformationUploads = config.GetBool("TransformationDebugger.disableTransformationStatusUploads", false)
}

type TransformationStatusUploader struct {
}

func IsUploadEnabled(versionID string) bool {
	configSubscriberLock.RLock()
	defer configSubscriberLock.RUnlock()
	_, ok := uploadEnabledTransformations[versionID]
	return ok
}

//Setup initializes this module
func Setup() {
	url := fmt.Sprintf("%s/dataplane/eventTransformStatus", configBackendURL)
	transformationStatusUploader := &TransformationStatusUploader{}
	uploader = debugger.New(url, transformationStatusUploader)
	uploader.Setup()

	rruntime.Go(func() {
		backendConfigSubscriber()
	})
}

//RecordTransformationStatus is used to put the transform event in the eventBatchChannel,
//which will be processed by handleEvents.
func RecordTransformationStatus(tid, sid, did string, eb, ea map[string]interface{}, iserror bool) bool {
	//if disableTransformationUploads is true, return;
	if disableTransformationUploads {
		return false
	}

	uploader.RecordEvent(&TransformStatusT{TransformationID: tid,
		SourceID:      sid,
		DestinationID: did,
		EventBefore:   eb,
		EventAfter:    ea,
		IsError:       iserror})
	return true
}

func (transformationStatusUploader *TransformationStatusUploader) Transform(data interface{}) ([]byte, error) {
	eventBuffer := data.([]interface{})
	uploadT := UploadT{Payload: eventBuffer}

	rawJSON, err := json.Marshal(uploadT)
	if err != nil {
		pkgLogger.Debugf(string(rawJSON))
		misc.AssertErrorIfDev(err)
		return nil, err
	}

	return rawJSON, nil
}

func updateConfig(sources backendconfig.ConfigT) {
	configSubscriberLock.Lock()
	uploadEnabledTransformations = make(map[string]bool)
	for _, source := range sources.Sources {
		for _, destination := range source.Destinations {
			for _, transformation := range destination.Transformations {
				//TODO Uncomment
				//if transformation.eventTransform {
				uploadEnabledTransformations[transformation.VersionID] = true
				//}
			}
		}
	}
	configSubscriberLock.Unlock()
}

func backendConfigSubscriber() {
	configChannel := make(chan utils.DataEvent)
	backendconfig.Subscribe(configChannel, backendconfig.TopicProcessConfig)
	for {
		config := <-configChannel
		updateConfig(config.Data.(backendconfig.ConfigT))
	}
}
