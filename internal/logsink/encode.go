package logsink

import (
	"bytes"
	"compress/gzip"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strconv"
)

// maxBodyBytes is the largest uncompressed body encode returns. The store
// accepts 16 MiB; a batch of batchBytes of entries is at most about 7 MiB
// even when every byte of every line is a control character (six bytes in
// JSON), so this is a guard and not a limit that is ever reached.
const maxBodyBytes = 12 << 20

var errBodyTooLarge = errors.New("logsink: encoded batch exceeds the push size limit")

// encode returns the gzip-compressed Loki JSON push body for items:
// {"streams":[{"stream":{labels},"values":[["ns","line",{meta}],...]}]}.
// Entries with the same label set share a stream; order within a stream is
// the order of items. The metadata element is left out when there is none.
func encode(items []item) ([]byte, error) {
	var order []string
	groups := make(map[string][]int)
	for i := range items {
		k := items[i].stream
		if _, ok := groups[k]; !ok {
			order = append(order, k)
		}
		groups[k] = append(groups[k], i)
	}

	var raw bytes.Buffer
	enc := jsontext.NewEncoder(&raw)
	toks := []jsontext.Token{jsontext.BeginObject, jsontext.String("streams"), jsontext.BeginArray}
	for _, key := range order {
		idx := groups[key]
		toks = append(toks, jsontext.BeginObject, jsontext.String("stream"), jsontext.BeginObject)
		for _, l := range items[idx[0]].labels {
			toks = append(toks, jsontext.String(l.k), jsontext.String(l.v))
		}
		toks = append(toks, jsontext.EndObject, jsontext.String("values"), jsontext.BeginArray)
		for _, i := range idx {
			it := &items[i]
			toks = append(toks, jsontext.BeginArray,
				jsontext.String(strconv.FormatInt(it.ts, 10)), jsontext.String(it.line))
			if len(it.meta) > 0 {
				toks = append(toks, jsontext.BeginObject)
				for _, m := range it.meta {
					toks = append(toks, jsontext.String(m.k), jsontext.String(m.v))
				}
				toks = append(toks, jsontext.EndObject)
			}
			toks = append(toks, jsontext.EndArray)
			if len(toks) > 4096 {
				if err := writeTokens(enc, toks); err != nil {
					return nil, err
				}
				toks = toks[:0]
				if raw.Len() > maxBodyBytes {
					return nil, errBodyTooLarge
				}
			}
		}
		toks = append(toks, jsontext.EndArray, jsontext.EndObject)
	}
	toks = append(toks, jsontext.EndArray, jsontext.EndObject)
	if err := writeTokens(enc, toks); err != nil {
		return nil, err
	}
	if raw.Len() > maxBodyBytes {
		return nil, errBodyTooLarge
	}

	var out bytes.Buffer
	gz := gzip.NewWriter(&out)
	if _, err := gz.Write(raw.Bytes()); err != nil {
		return nil, fmt.Errorf("logsink: compress batch: %w", err)
	}
	if err := gz.Close(); err != nil {
		return nil, fmt.Errorf("logsink: compress batch: %w", err)
	}
	return out.Bytes(), nil
}

func writeTokens(enc *jsontext.Encoder, toks []jsontext.Token) error {
	for _, t := range toks {
		if err := enc.WriteToken(t); err != nil {
			return fmt.Errorf("logsink: encode batch: %w", err)
		}
	}
	return nil
}
