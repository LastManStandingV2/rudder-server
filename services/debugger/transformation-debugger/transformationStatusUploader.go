package transformationdebugger

import (
	"encoding/json"
	"fmt"

	"github.com/rudderlabs/rudder-server/config"
	"github.com/rudderlabs/rudder-server/services/debugger"
	"github.com/rudderlabs/rudder-server/utils/logger"
	"github.com/rudderlabs/rudder-server/utils/misc"
)

//GatewayEventBatchT is a structure to hold batch of events
type TransformEventT struct {
	TransformationID string          `json:"transformationId"`
	SourceID         string          `json:"sourceId"`
	DestinationID    string          `json:"destinationId"`
	EventBefore      json.RawMessage `json:"eventBefore"`
	EventAfter       json.RawMessage `json:"eventAfter"`
	IsError          bool            `json:"error"`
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

//Setup initializes this module
func Setup() {
	url := fmt.Sprintf("%s/dataplane/eventTransformStatus", configBackendURL)
	transformationStatusUploader := &TransformationStatusUploader{}
	uploader = debugger.New(url, transformationStatusUploader)
	uploader.Setup()
}

//RecordTransformationStatus is used to put the transform event in the eventBatchChannel,
//which will be processed by handleEvents.
func RecordTransformationStatus(tid, sid, did string, eb, ea json.RawMessage, iserror bool) bool {
	//if disableTransformationUploads is true, return;
	if disableTransformationUploads {
		return false
	}

	uploader.RecordEvent(&TransformEventT{TransformationID: tid,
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
