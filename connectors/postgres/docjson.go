package postgres

import (
	"bytes"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

type documentRules struct {
	checkKey func(path, key string) error
	stripNUL bool
}

func prepareDoc(doc bson.Raw, primaryKey []string) (bson.Raw, error) {
	size, _, ok := bsoncore.ReadLength(doc)
	if !ok || size < 5 || int(size) != len(doc) {
		return nil, fmt.Errorf("malformed BSON document")
	}
	if err := doc.Validate(); err != nil {
		return nil, fmt.Errorf("malformed BSON document")
	}
	rules := documentRules{checkKey: rejectWrapperKey, stripNUL: true}
	replacement, err := rules.fields(doc, "", false, primaryKey)
	if err != nil {
		return nil, err
	}
	if replacement != nil {
		return replacement, nil
	}
	return doc, nil
}

func stripColumnNUL(data []byte, primaryKey []string) ([]byte, error) {
	replacement, err := (documentRules{stripNUL: true}).fields(data, "", false, primaryKey)
	if replacement != nil || err != nil {
		return replacement, err
	}
	return data, nil
}

func (r documentRules) fields(doc bson.Raw, path string, array bool, primaryKey []string) ([]byte, error) {
	elements, err := doc.Elements()
	if err != nil {
		return nil, fmt.Errorf("malformed BSON document")
	}
	var seen map[string]struct{}
	if !array {
		seen = make(map[string]struct{}, len(elements))
	}
	changed := false
	for i, el := range elements {
		key := el.Key()
		var child string
		rules := r
		if array {
			child = path + "[" + strconv.Itoa(i) + "]"
		} else {
			child = joinPath(path, key)
			if !utf8.ValidString(key) {
				return nil, fmt.Errorf("invalid UTF-8 in field name under %q", path)
			}
			if _, dup := seen[key]; dup {
				return nil, fmt.Errorf("duplicate field %q", child)
			}
			seen[key] = struct{}{}
			if r.checkKey != nil {
				if err := r.checkKey(child, key); err != nil {
					return nil, err
				}
			}
			if primaryKey != nil {
				if r.checkKey == nil && path == "" && slices.Contains(primaryKey, key) || r.checkKey != nil && (key == idField || key != docIDColumn && slices.Contains(primaryKey, key)) {
					rules.stripNUL = false
				}
			}
		}
		v := el.Value()
		data, err := rules.value(v, child)
		if err != nil {
			return nil, err
		}
		if data != nil {
			elements[i] = bsoncore.AppendValueElement(nil, key, bsoncore.Value{Type: bsoncore.Type(v.Type), Data: data})
			changed = true
		}
	}
	if !changed {
		return nil, nil
	}
	if array {
		err = bson.RawArray(doc).Validate()
	} else {
		err = doc.Validate()
	}
	if err != nil {
		return nil, fmt.Errorf("malformed BSON container at %q", path)
	}
	fields := make([][]byte, len(elements))
	for i, el := range elements {
		fields[i] = el
	}
	return bsoncore.BuildDocument(make([]byte, 0, len(doc)), fields...), nil
}

func (r documentRules) value(v bson.RawValue, path string) ([]byte, error) {
	switch v.Type {
	case bson.TypeString:
		return r.stringValue(v.Value, path)
	case bson.TypeJavaScript:
		s, _ := v.JavaScriptOK()
		return nil, checkText(s, path)
	case bson.TypeSymbol:
		s, _ := v.SymbolOK()
		return nil, checkText(s, path)
	case bson.TypeRegex:
		pattern, options, _ := v.RegexOK()
		if err := checkText(pattern, path); err != nil {
			return nil, err
		}
		return nil, checkText(options, path)
	case bson.TypeDBPointer:
		ns, _, _ := v.DBPointerOK()
		return nil, checkText(ns, path)
	case bson.TypeCodeWithScope:
		code, scope, rest, ok := bsoncore.ReadCodeWithScope(v.Value)
		if !ok || len(rest) != 0 || v.Value[len(v.Value)-len(scope)-1] != 0 {
			return nil, fmt.Errorf("malformed BSON code with scope at %q", path)
		}
		if err := checkText(code, path); err != nil {
			return nil, err
		}
		data, err := r.fields(bson.Raw(scope), joinPath(path, "$scope"), false, nil)
		if data != nil {
			return bsoncore.AppendCodeWithScope(nil, code, data), nil
		}
		return nil, err
	case bson.TypeEmbeddedDocument, bson.TypeArray:
		return r.fields(v.Value, path, v.Type == bson.TypeArray, nil)
	}
	return nil, nil
}

func (r documentRules) stringValue(raw []byte, path string) ([]byte, error) {
	size, data, ok := bsoncore.ReadLength(raw)
	if !ok || size < 1 || int(size) != len(data) || data[len(data)-1] != 0 {
		return nil, fmt.Errorf("malformed BSON string at %q", path)
	}
	payload := data[:len(data)-1]
	if !utf8.Valid(payload) {
		return nil, fmt.Errorf("invalid UTF-8 in value at %q", path)
	}
	prefix, tail, found := bytes.Cut(payload, []byte{0})
	if !found {
		return nil, nil
	}
	if !r.stripNUL {
		return nil, fmt.Errorf("U+0000 in value at %q", path)
	}
	remainingNULs := bytes.Count(tail, []byte{0})
	out := make([]byte, len(raw)-1-remainingNULs)
	bsoncore.UpdateLength(out, 0, int32(len(out)-4))
	writeAt := 4 + copy(out[4:], prefix)
	switch {
	case remainingNULs == 0:
		copy(out[writeAt:], tail)
	case remainingNULs < len(tail):
		for _, b := range tail {
			out[writeAt] = b
			if b != 0 {
				writeAt++
			}
		}
		out[writeAt] = 0
	}
	return out, nil
}

func checkText(s, path string) error {
	if !utf8.ValidString(s) {
		return fmt.Errorf("invalid UTF-8 in value at %q", path)
	}
	if strings.IndexByte(s, 0) >= 0 {
		return fmt.Errorf("U+0000 in value at %q", path)
	}
	return nil
}

func joinPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

var wrapperKeys = map[string]struct{}{
	"$numberInt": {}, "$numberLong": {}, "$numberDouble": {}, "$numberDecimal": {}, "$oid": {}, "$date": {},
	"$binary": {}, "$uuid": {}, "$regularExpression": {}, "$timestamp": {}, "$symbol": {}, "$code": {},
	"$scope": {}, "$minKey": {}, "$maxKey": {}, "$undefined": {}, "$dbPointer": {},
}

func rejectWrapperKey(path, key string) error {
	if _, ok := wrapperKeys[key]; ok {
		return fmt.Errorf("extended JSON type wrapper key at %q", path)
	}
	return nil
}
