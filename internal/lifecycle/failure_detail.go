package lifecycle

import (
	"encoding/json/v2"
	"strings"
	"unicode"
	"unicode/utf8"

	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// maxFailureDetail bounds, in bytes, the node message kept with a failure
// event.
const maxFailureDetail = 512

// eventDataDetail is the member of a state.error event's data that carries
// the node's failure message. It is operator data: webhook deliveries pick
// their members by name and never send it.
const eventDataDetail = "detail"

// failureDetail is the node's message for a failed call, safe to log and to
// store: only the gRPC status message (never the request, which may carry
// env), control characters turned into spaces, invalid UTF-8 replaced, and
// at most maxFailureDetail bytes, cut on a rune boundary.
func failureDetail(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.ToValidUTF8(status.Convert(err).Message(), "�")
	msg = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, msg)
	msg = strings.TrimSpace(msg)
	if len(msg) <= maxFailureDetail {
		return msg
	}
	cut := maxFailureDetail
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut]
}

// failureEvent is the state event of a failure carrying detail. An empty
// detail, or one that cannot be encoded, leaves the data empty.
func failureEvent(detail string) db.EventInput {
	if detail == "" {
		return db.EventInput{}
	}
	data, err := json.Marshal(map[string]string{eventDataDetail: detail})
	if err != nil {
		return db.EventInput{}
	}
	return db.EventInput{Data: string(data)}
}
