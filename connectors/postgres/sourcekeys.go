package postgres

import (
	"fmt"
	"slices"
	"strings"

	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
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
	if strings.Contains(name, ".") || !(format == "uuid-n-string" && typ == "uuid" || format == "string" && typ == "text") {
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

func (keys sourceKeyFormats) stringValue(name string, value bson.RawValue, csharpLegacyUUID bool) (string, error) {
	if csharpLegacyUUID && keys[name] == "uuid-n-string" && value.Type == bson.TypeBinary {
		var binary bson.Binary
		if err := value.Unmarshal(&binary); err != nil {
			return "", err
		}
		if binary.Subtype == bson.TypeBinaryUUIDOld {
			converted, err := bsonValueForPostgres(name, binary, true)
			if err != nil {
				return "", err
			}
			return strings.ReplaceAll(converted.(pgtype.UUID).String(), "-", ""), nil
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
		if _, present := parts[name]; present || keys[name] == "" {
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
		expressions[i] = pgx.Identifier{name}.Sanitize()
		if keys[name] == "uuid-n-string" {
			expressions[i] = "replace(" + expressions[i] + "::text, '-', '')"
		}
	}
	order := make([]string, len(primary))
	for i, name := range primary {
		order[i] = pgx.Identifier{name}.Sanitize()
	}
	return fmt.Sprintf("SELECT ARRAY[%s] FROM %s ORDER BY %s", strings.Join(expressions, ", "), SanitizeNamespace(table), strings.Join(order, ", ")), nil
}

func scanSourceStrings(row keyRows) ([]bson.RawValue, error) {
	var values []string
	if err := row.Scan(&values); err != nil {
		return nil, toConnectError(err)
	}
	tuple := make([]bson.RawValue, len(values))
	for i, value := range values {
		typ, data, err := bson.MarshalValue(value)
		if err != nil {
			return nil, err
		}
		tuple[i] = bson.RawValue{Type: typ, Value: data}
	}
	return tuple, nil
}
