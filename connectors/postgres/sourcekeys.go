package postgres

import (
	"fmt"
	"slices"
	"strings"

	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"github.com/jackc/pgx/v5"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type sourceKeyFormats map[string]string

func (keys *sourceKeyFormats) add(name, typ, comment string, nondeterministicCollation bool) error {
	format, marked := strings.CutPrefix(comment, "dsync-key:")
	if !marked {
		return nil
	}
	if nondeterministicCollation {
		return fmt.Errorf("source key column %q requires a deterministic collation", name)
	}
	if strings.Contains(name, ".") || !((format == "uuid-n-string" || format == "csharp-legacy-uuid") && typ == "uuid" || (format == "string" || format == "objectid" || format == "objectid-or-string") && typ == "text") {
		return fmt.Errorf("unsupported source key declaration for column %q", name)
	}
	if *keys == nil {
		*keys = make(sourceKeyFormats)
	}
	(*keys)[name] = format
	return nil
}

func (keys sourceKeyFormats) checkPrimaryKey(primary []string) error {
	if len(keys) == 0 {
		return nil
	}
	if len(primary) != len(keys) || !slices.Contains(primary, idField) {
		return fmt.Errorf("primary key must match the complete declared source key including _id")
	}
	for _, name := range primary {
		if keys[name] == "" {
			return fmt.Errorf("missing source key declaration for primary key column %q", name)
		}
	}
	return nil
}

func (keys sourceKeyFormats) postgresValue(name string, value any) any {
	if oid, ok := value.(bson.ObjectID); ok && (keys[name] == "objectid" || keys[name] == "objectid-or-string") {
		return oid.Hex()
	}
	return value
}

func (keys sourceKeyFormats) stringValue(name string, value bson.RawValue, csharpLegacyUUID bool) (string, error) {
	if keys[name] == "csharp-legacy-uuid" {
		if !csharpLegacyUUID || value.Type != bson.TypeBinary {
			return "", fmt.Errorf("source key column %q requires a C# legacy UUID and --csharp-legacy-uuid", name)
		}
		subtype, data, ok := value.BinaryOK()
		if !ok || subtype != bson.TypeBinaryUUIDOld || len(data) != uuidByteLength || len(value.Value) != 5+uuidByteLength {
			return "", fmt.Errorf("invalid C# legacy UUID in source key column %q", name)
		}
		return string(data), nil
	}
	if keys[name] == "objectid" {
		oid, ok := value.ObjectIDOK()
		if !ok || len(value.Value) != len(oid) {
			return "", fmt.Errorf("source key column %q needs a BSON ObjectId", name)
		}
		return oid.Hex(), nil
	}
	if keys[name] == "objectid-or-string" {
		if oid, ok := value.ObjectIDOK(); ok && len(value.Value) == len(oid) {
			return oid.Hex(), nil
		}
	}
	if value.Type != bson.TypeString {
		return "", fmt.Errorf("source key column %q needs a BSON string", name)
	}
	encoded, err := encodeID(value.Type, value.Value)
	if err != nil {
		return "", fmt.Errorf("source key column %q: %w", name, err)
	}
	text := strings.TrimPrefix(encoded, tagString)
	if keys[name] == "uuid-n-string" && (len(text) != 32 || strings.Trim(text, "0123456789abcdef") != "") {
		return "", fmt.Errorf("source key column %q needs a lowercase compact UUID", name)
	}
	if keys[name] == "objectid-or-string" && len(text) == 24 && strings.Trim(text, "0123456789abcdef") == "" {
		return "", fmt.Errorf("source key column %q has a string that looks like an ObjectId", name)
	}
	return text, nil
}

func (keys sourceKeyFormats) checkDocument(raw bson.Raw, parts map[string]string, csharpLegacyUUID bool) error {
	if len(keys) == 0 {
		return nil
	}
	elems, err := raw.Elements()
	if err != nil {
		return fmt.Errorf("invalid source document")
	}
	seen := make(map[string]bool, len(keys))
	for _, elem := range elems {
		name := elem.Key()
		if keys[name] == "" {
			continue
		}
		if seen[name] {
			return fmt.Errorf("source key column %q repeated in document", name)
		}
		text, err := keys.stringValue(name, elem.Value(), csharpLegacyUUID)
		if err != nil {
			return err
		}
		if parts != nil && parts[name] != text {
			return fmt.Errorf("source key column %q differs from document", name)
		}
		seen[name] = true
	}
	if len(seen) != len(keys) {
		return fmt.Errorf("incomplete source key in document")
	}
	return nil
}

func (keys sourceKeyFormats) checkUpdate(u *adiomv1.Update, csharpLegacyUUID bool) error {
	if len(keys) == 0 {
		return nil
	}
	parts := make(map[string]string, len(keys))
	for _, part := range u.GetId() {
		name := part.GetName()
		if _, present := parts[name]; present || keys[name] == "" || part.GetType() > 255 {
			return fmt.Errorf("unexpected or repeated source key part %q", name)
		}
		text, err := keys.stringValue(name, bson.RawValue{Type: bson.Type(part.GetType()), Value: part.GetData()}, csharpLegacyUUID)
		if err != nil {
			return err
		}
		parts[name] = text
	}
	if len(parts) != len(keys) {
		return fmt.Errorf("incomplete named source key in change")
	}
	if u.GetType() == adiomv1.UpdateType_UPDATE_TYPE_DELETE {
		return nil
	}
	return keys.checkDocument(u.GetData(), parts, csharpLegacyUUID)
}

func (keys sourceKeyFormats) scanQuery(table string, primary, fields []string) (string, error) {
	if err := keys.checkPrimaryKey(primary); err != nil {
		return "", err
	}
	names := append([]string{idField}, fields...)
	if len(names) != len(keys) {
		return "", fmt.Errorf("source key fields differ from declared columns")
	}
	expressions := make([]string, len(names))
	for i, name := range names {
		if keys[name] == "" || slices.Contains(names[:i], name) {
			return "", fmt.Errorf("unexpected or repeated source key field %q", name)
		}
		column := pgx.Identifier{name}.Sanitize()
		switch keys[name] {
		case "csharp-legacy-uuid":
			expressions[i] = "'" + tagLegacyUUID + "' || " + column + "::text"
		case "uuid-n-string":
			expressions[i] = "'" + tagString + "' || replace(" + column + "::text, '-', '')"
		case "objectid":
			expressions[i] = "'" + tagObjectID + "' || " + column
		case "objectid-or-string":
			expressions[i] = "CASE WHEN " + column + " ~ '^[0-9a-f]{24}$' THEN '" + tagObjectID + "' ELSE '" + tagString + "' END || " + column
		case "string":
			expressions[i] = "'" + tagString + "' || " + column
		}
	}
	order := []string{pgx.Identifier{idField}.Sanitize()}
	for _, name := range primary {
		if name != idField {
			order = append(order, pgx.Identifier{name}.Sanitize())
		}
	}
	return fmt.Sprintf("SELECT ARRAY[%s] FROM %s ORDER BY %s", strings.Join(expressions, ", "), SanitizeNamespace(table), strings.Join(order, ", ")), nil
}

func scanSourceKeys(row keyRows) ([]bson.RawValue, error) {
	var values []string
	if err := row.Scan(&values); err != nil {
		return nil, toConnectError(err)
	}
	tuple := make([]bson.RawValue, len(values))
	for i, value := range values {
		key, err := decodeID(value)
		if err != nil {
			return nil, err
		}
		tuple[i] = key
	}
	return tuple, nil
}
