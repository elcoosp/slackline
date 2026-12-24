package journal

import "encoding/json"

func jsonMarshal(rec Record) ([]byte, error) {
	return json.Marshal(rec)
}
