package postgres

import (
	"bytes"
	"fmt"
	"net/netip"
	"uuid"

	"github.com/jackc/pgx/v5/pgtype"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type columnUUID struct{ uuid.UUID }

func (u columnUUID) UUIDValue() (pgtype.UUID, error) {
	return pgtype.UUID{Bytes: u.UUID, Valid: true}, nil
}

// bsonToMap converts BSON data to a map[string]interface{}. The _id field is
// removed when it is synthetic rather than a destination column.
func bsonToMap(reg *bson.Registry, data []byte, preserveID, csharpLegacyUUID bool) (map[string]interface{}, error) {
	var m map[string]interface{}
	dec := bson.NewDecoder(bson.NewDocumentReader(bytes.NewReader(data)))
	dec.SetRegistry(reg)
	dec.DefaultDocumentMap()
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if !preserveID {
		delete(m, "_id")
	}
	for key, value := range m {
		converted, err := bsonValueForPostgres(key, value, csharpLegacyUUID)
		if err != nil {
			return nil, err
		}
		m[key] = converted
	}

	return m, nil
}

func bsonValueForPostgres(field string, value interface{}, csharpLegacyUUID bool) (interface{}, error) {
	if text, ok := value.(string); ok {
		return text, checkText(text, field)
	}
	binary, ok := value.(bson.Binary)
	if !ok {
		return bsonJSONValue(value, csharpLegacyUUID)
	}
	switch binary.Subtype {
	case bson.TypeBinaryGeneric:
		return binary.Data, nil
	case bson.TypeBinaryUUIDOld:
		if !csharpLegacyUUID {
			return nil, fmt.Errorf("BSON legacy UUID subtype 3 is not supported for field %q", field)
		}
		fallthrough
	case bson.TypeBinaryUUID:
		if len(binary.Data) != 16 {
			return nil, fmt.Errorf("BSON UUID field %q has %d bytes, expected 16", field, len(binary.Data))
		}
		data := binary.Data
		if binary.Subtype == bson.TypeBinaryUUIDOld {
			data = swapLegacyUUID(data)
		}
		return columnUUID{uuid.UUID(data)}, nil
	default:
		return value, nil
	}
}

func bsonJSONValue(value any, csharpLegacyUUID bool) (any, error) {
	switch value := value.(type) {
	case bson.Binary:
		if value.Subtype != bson.TypeBinaryUUID && (value.Subtype != bson.TypeBinaryUUIDOld || !csharpLegacyUUID) {
			return value, nil
		}
		return bsonValueForPostgres("jsonb", value, csharpLegacyUUID)
	case bson.D:
		for i, field := range value {
			converted, err := bsonJSONValue(field.Value, csharpLegacyUUID)
			if err != nil {
				return nil, err
			}
			value[i].Value = converted
		}
	case map[string]interface{}:
		for key, nested := range value {
			converted, err := bsonJSONValue(nested, csharpLegacyUUID)
			if err != nil {
				return nil, err
			}
			value[key] = converted
		}
	case bson.A:
		for i, nested := range value {
			converted, err := bsonJSONValue(nested, csharpLegacyUUID)
			if err != nil {
				return nil, err
			}
			value[i] = converted
		}
	}
	return value, nil
}

func bsonSafeValue(value any) any {
	switch value := value.(type) {
	case netip.Addr:
		return value.String()
	case netip.Prefix:
		return value.String()
	case map[string]interface{}:
		result := make(map[string]interface{}, len(value))
		for key, nested := range value {
			result[key] = bsonSafeValue(nested)
		}
		return result
	case []interface{}:
		result := make([]interface{}, len(value))
		for i, nested := range value {
			result[i] = bsonSafeValue(nested)
		}
		return result
	default:
		return value
	}
}

// marshalWithRegistry marshals val using the given registry
func marshalWithRegistry(reg *bson.Registry, val any) ([]byte, error) {
	var buf bytes.Buffer
	enc := bson.NewEncoder(bson.NewDocumentWriter(&buf))
	enc.SetRegistry(reg)
	if err := enc.Encode(bsonSafeValue(val)); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// marshalValueWithRegistry marshals a single value using the given registry
func marshalValueWithRegistry(reg *bson.Registry, val any) (bson.Type, []byte, error) {
	var buf bytes.Buffer
	enc := bson.NewEncoder(bson.NewDocumentWriter(&buf))
	enc.SetRegistry(reg)
	if err := enc.Encode(bson.D{{Key: "v", Value: bsonSafeValue(val)}}); err != nil {
		return 0, nil, err
	}
	raw := bson.Raw(buf.Bytes())
	rv := raw.Lookup("v")
	return rv.Type, rv.Value, nil
}
