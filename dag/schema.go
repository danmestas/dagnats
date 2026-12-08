package dag

import (
	"encoding/json"
	"fmt"
	"math"
)

// ValidateSchema validates data against a JSON Schema subset.
// Supports: type (string, number, integer, boolean, object, array),
// required, properties (nested). Returns nil if schema is nil.
func ValidateSchema(
	schema json.RawMessage, data json.RawMessage,
) error {
	if schema == nil {
		return nil
	}
	var s schemaNode
	if err := json.Unmarshal(schema, &s); err != nil {
		return fmt.Errorf("invalid schema: %w", err)
	}
	var value any
	if err := json.Unmarshal(data, &value); err != nil {
		return fmt.Errorf("invalid data: %w", err)
	}
	return validateNode(s, value, "")
}

type schemaNode struct {
	Type       string                `json:"type"`
	Required   []string              `json:"required"`
	Properties map[string]schemaNode `json:"properties"`
}

// validateNode checks a value against a schema node at the given path.
//
// recursion:allow bounded by schema nesting depth (typically <20
// levels), which is fixed by the registered workflow definition rather
// than by runtime input.
func validateNode(
	s schemaNode, value any, path string,
) error {
	if s.Type != "" {
		if err := checkType(s.Type, value, path); err != nil {
			return err
		}
	}
	obj, isObj := value.(map[string]any)
	if isObj && len(s.Required) > 0 {
		for _, key := range s.Required {
			if _, exists := obj[key]; !exists {
				return fmt.Errorf(
					"%s: missing required field %q", path, key,
				)
			}
		}
	}
	if isObj && len(s.Properties) > 0 {
		for key, propSchema := range s.Properties {
			val, exists := obj[key]
			if !exists {
				continue
			}
			childPath := path + "." + key
			if path == "" {
				childPath = key
			}
			if err := validateNode(
				propSchema, val, childPath,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkType(
	expected string, value any, path string,
) error {
	if expected == "" {
		panic("checkType: empty expected type")
	}
	if expected == "integer" {
		if n, ok := value.(float64); ok &&
			!math.IsNaN(n) && !math.IsInf(n, 0) &&
			math.Trunc(n) == n {
			return nil
		}
	}
	actual := jsonType(value)
	if actual == "" {
		panic("checkType: empty actual type")
	}
	if actual != expected {
		if path == "" {
			path = "(root)"
		}
		return fmt.Errorf(
			"%s: expected type %q, got %q", path, expected, actual,
		)
	}
	return nil
}

func jsonType(v any) string {
	switch v.(type) {
	case string:
		return "string"
	case float64:
		return "number"
	case bool:
		return "boolean"
	case map[string]any:
		return "object"
	case []any:
		return "array"
	case nil:
		return "null"
	default:
		return "unknown"
	}
}
