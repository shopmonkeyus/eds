// SOME CODE COPIED/MODIFIED FROM
// https://github.com/pingcap/tidb/blob/eafb78a9c6b8ff6f9c00188ca16fc63b41ae4e56/pkg/util/sqlexec/utils.go
//
// Copyright 2021 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var looksLikeJSONTimestamp = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(.\d{1,})?Z$`)

func quoteValue(arg any) string {
	var buf []byte
	// fmt.Println(arg, reflect.TypeOf(arg))
	switch v := arg.(type) {
	case nil:
		return "NULL"
	case int:
		buf = appendSQLArgInt(buf, v)
	case int8:
		buf = appendSQLArgInt(buf, v)
	case int16:
		buf = appendSQLArgInt(buf, v)
	case int32:
		buf = appendSQLArgInt(buf, v)
	case int64:
		buf = appendSQLArgInt(buf, v)
	case uint:
		buf = appendSQLArgUint(buf, v)
	case uint8:
		buf = appendSQLArgUint(buf, v)
	case uint16:
		buf = appendSQLArgUint(buf, v)
	case uint32:
		buf = appendSQLArgUint(buf, v)
	case uint64:
		buf = appendSQLArgUint(buf, v)
	case float32:
		buf = strconv.AppendFloat(buf, float64(v), 'g', -1, 32)
	case float64:
		buf = strconv.AppendFloat(buf, v, 'g', -1, 64)
	case bool:
		buf = appendSQLArgBool(buf, v)
	case time.Time:
		if v.IsZero() {
			buf = append(buf, "'0000-00-00'"...)
		} else {
			buf = append(buf, '\'')
			buf = v.AppendFormat(buf, "2006-01-02 15:04:05.999999")
			buf = append(buf, '\'')
		}
	case *time.Time:
		if v.IsZero() {
			buf = append(buf, "'0000-00-00'"...)
		} else {
			buf = append(buf, '\'')
			buf = v.AppendFormat(buf, "2006-01-02 15:04:05.999999")
			buf = append(buf, '\'')
		}
	case json.RawMessage:
		buf = appendSQLArgString(buf, string(v))
	case []byte:
		if v == nil {
			buf = append(buf, "NULL"...)
		} else {
			buf = append(buf, "X'"...)
			buf = hex.AppendEncode(buf, v)
			buf = append(buf, '\'')
		}
	case string:
		if looksLikeJSONTimestamp.MatchString(v) {
			tv, err := time.Parse(time.RFC3339Nano, v)
			if err != nil {
				panic(fmt.Errorf("error parsing: %v. %w", v, err))
			}
			if tv.Year() < 1970 {
				// mysql timestamp range is '1970-01-01 00:00:01.000000' UTC to '2038-01-19 03:14:07.499999'
				tv = time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC)
			}
			buf = append(buf, '\'')
			buf = tv.AppendFormat(buf, "2006-01-02 15:04:05.999999")
			buf = append(buf, '\'')
		} else {
			buf = appendSQLArgString(buf, v)
		}
	case []string:
		for i, k := range v {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = appendSQLArgString(buf, k)
		}
	case []float32:
		for i, k := range v {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = strconv.AppendFloat(buf, float64(k), 'g', -1, 32)
		}
	case []float64:
		for i, k := range v {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = strconv.AppendFloat(buf, k, 'g', -1, 64)
		}
	case map[string]interface{}:
		jv, _ := json.Marshal(v)
		buf = appendSQLArgString(buf, string(jv))
	case []interface{}:
		jv, _ := json.Marshal(v)
		buf = appendSQLArgString(buf, string(jv))
	default:
		// slow path based on reflection
		reflectTp := reflect.TypeOf(arg)
		kind := reflectTp.Kind()
		switch kind {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			buf = appendSQLArgInt(buf, reflect.ValueOf(arg).Int())
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			buf = appendSQLArgUint(buf, reflect.ValueOf(arg).Uint())
		case reflect.Float32:
			buf = strconv.AppendFloat(buf, reflect.ValueOf(arg).Float(), 'g', -1, 32)
		case reflect.Float64:
			buf = strconv.AppendFloat(buf, reflect.ValueOf(arg).Float(), 'g', -1, 64)
		case reflect.Bool:
			buf = appendSQLArgBool(buf, reflect.ValueOf(arg).Bool())
		case reflect.String:
			buf = appendSQLArgString(buf, reflect.ValueOf(arg).String())
		default:
			panic(fmt.Errorf("unsupported argument: %v (%s)", arg, reflect.TypeOf(arg)))
		}
	}
	return string(buf)
}

func appendSQLArgInt[T ~int | ~int8 | ~int16 | ~int32 | ~int64](buf []byte, v T) []byte {
	return strconv.AppendInt(buf, int64(v), 10)
}

func appendSQLArgUint[T ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64](buf []byte, v T) []byte {
	return strconv.AppendUint(buf, uint64(v), 10)
}

func appendSQLArgBool(buf []byte, v bool) []byte {
	if v {
		return append(buf, '1')
	}
	return append(buf, '0')
}

// MySQL may run with NO_BACKSLASH_ESCAPES, where a backslash is a plain character.
// A string with a quote, backslash or NUL is sent as a utf8mb4 hex literal, which
// reads the same in either mode; any other string needs no escaping
func appendSQLArgString(buf []byte, s string) []byte {
	if strings.ContainsAny(s, "'\\\x00") { // single quote, single backslash, and NUL character
		buf = append(buf, "_utf8mb4 X'"...)
		buf = hex.AppendEncode(buf, []byte(s))
		return append(buf, '\'')
	}
	buf = append(buf, '\'')
	buf = append(buf, s...)
	return append(buf, '\'')
}
