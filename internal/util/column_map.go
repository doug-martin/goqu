package util

import (
	"reflect"
	"slices"
	"sort"
	"strings"

	"github.com/doug-martin/goqu/v9/internal/tag"
)

type (
	ColumnData struct {
		ColumnName   string
		FieldIndex   []int
		ShouldInsert bool
		ShouldUpdate bool
		// SkipSelect (the zero value selects the column) is set by the skipselect tag, the column is not added to a
		// SELECT built from the struct. The column is still scanned when it is selected.
		SkipSelect     bool
		DefaultIfEmpty bool
		OmitNil        bool
		OmitEmpty      bool
		// Opaque is set by the opaque tag or a registered type, the value is sent as a single value
		Opaque bool
		GoType reflect.Type
	}
	ColumnMap map[string]ColumnData
)

// parents are the struct types that contain t. A field of one of these types is left out, following it would never end.
func newColumnMap(t reflect.Type, fieldIndex []int, prefixes []string, parents []reflect.Type) (ColumnMap, bool) {
	parents = append(slices.Clip(parents), t)
	cm, n := ColumnMap{}, t.NumField()
	var subColMaps []ColumnMap
	var skippedCycle bool
	for i := 0; i < n; i++ {
		f := t.Field(i)
		// opaque fields (the opaque tag or a registered type) are one column, never flattened
		opaque := tag.New("goqu", f.Tag).Contains(opaqueTagName) || isOpaqueType(f.Type)
		if f.Anonymous && !opaque && (f.Type.Kind() == reflect.Struct || f.Type.Kind() == reflect.Ptr) {
			goquTag := tag.New("db", f.Tag)
			if !goquTag.Contains("-") {
				if slices.Contains(parents, structType(f.Type)) {
					skippedCycle = true
					continue
				}
				subCm, subSkipped := getStructColumnMap(&f, fieldIndex, goquTag.Values(), prefixes, parents)
				skippedCycle = skippedCycle || subSkipped
				subColMaps = append(subColMaps, subCm.inheritSkipTags(tag.New("goqu", f.Tag)))
			}
		} else if f.PkgPath == "" {
			dbTag := tag.New("db", f.Tag)
			// if PkgPath is empty then it is an exported field
			columnName := getColumnName(&f, dbTag)
			if !shouldIgnoreField(dbTag) {
				if !opaque && !implementsScanner(f.Type) {
					if slices.Contains(parents, structType(f.Type)) {
						skippedCycle = true
						continue
					}
					subCm, subSkipped := getStructColumnMap(&f, fieldIndex, []string{columnName}, prefixes, parents)
					if len(subCm) != 0 || subSkipped {
						skippedCycle = skippedCycle || subSkipped
						subColMaps = append(subColMaps, subCm.inheritSkipTags(tag.New("goqu", f.Tag)))
						continue
					}
				}
				goquTag := tag.New("goqu", f.Tag)
				columnName = strings.Join(append(prefixes, columnName), ".")
				cm[columnName] = newColumnData(&f, columnName, fieldIndex, goquTag)
			}
		}
	}
	return cm.Merge(subColMaps), skippedCycle
}

func (cm ColumnMap) Cols() []string {
	structCols := make([]string, 0, len(cm))
	for key := range cm {
		structCols = append(structCols, key)
	}
	sort.Strings(structCols)
	return structCols
}

// inheritSkipTags applies the skipinsert, skipupdate and skipselect options of a struct field to every column that was
// flattened out of that field, so that e.g. `goqu:"skipinsert"` on a nested struct skips all of its columns.
func (cm ColumnMap) inheritSkipTags(goquTag tag.Options) ColumnMap {
	skipInsert, skipUpdate := goquTag.Contains(skipInsertTagName), goquTag.Contains(skipUpdateTagName)
	skipSelect := goquTag.Contains(skipSelectTagName)
	if !skipInsert && !skipUpdate && !skipSelect {
		return cm
	}
	for key, val := range cm {
		if skipInsert {
			val.ShouldInsert = false
		}
		if skipUpdate {
			val.ShouldUpdate = false
		}
		if skipSelect {
			val.SkipSelect = true
		}
		cm[key] = val
	}
	return cm
}

func (cm ColumnMap) Merge(colMaps []ColumnMap) ColumnMap {
	for _, subCm := range colMaps {
		for key, val := range subCm {
			if _, ok := cm[key]; !ok {
				cm[key] = val
			}
		}
	}
	return cm
}

func implementsScanner(t reflect.Type) bool {
	if IsPointer(t.Kind()) {
		t = t.Elem()
	}
	if reflect.PointerTo(t).Implements(scannerType) {
		return true
	}
	if !IsStruct(t.Kind()) {
		return true
	}

	return false
}

func newColumnData(f *reflect.StructField, columnName string, fieldIndex []int, goquTag tag.Options) ColumnData {
	return ColumnData{
		ColumnName:     columnName,
		ShouldInsert:   !goquTag.Contains(skipInsertTagName),
		ShouldUpdate:   !goquTag.Contains(skipUpdateTagName),
		SkipSelect:     goquTag.Contains(skipSelectTagName),
		DefaultIfEmpty: goquTag.Contains(defaultIfEmptyTagName),
		OmitNil:        goquTag.Contains(omitNilTagName),
		OmitEmpty:      goquTag.Contains(omitEmptyTagName),
		Opaque:         goquTag.Contains(opaqueTagName) || isOpaqueType(f.Type),
		FieldIndex:     concatFieldIndexes(fieldIndex, f.Index),
		GoType:         f.Type,
	}
}

func getStructColumnMap(
	f *reflect.StructField,
	fieldIndex []int,
	fieldNames, prefixes []string,
	parents []reflect.Type,
) (ColumnMap, bool) {
	subFieldIndexes := concatFieldIndexes(fieldIndex, f.Index)
	subPrefixes := prefixes
	subPrefixes = append(subPrefixes, fieldNames...)
	return newColumnMap(structType(f.Type), subFieldIndexes, subPrefixes, parents)
}

// structType returns the type a field of type t is flattened into.
func structType(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Ptr {
		return t.Elem()
	}
	return t
}

func getColumnName(f *reflect.StructField, dbTag tag.Options) string {
	if dbTag.IsEmpty() {
		return columnRenameFunction(f.Name)
	}
	return dbTag.Values()[0]
}

func shouldIgnoreField(dbTag tag.Options) bool {
	if dbTag.Equals("-") {
		return true
	} else if dbTag.IsEmpty() && ignoreUntaggedFields {
		return true
	}

	return false
}

// safely concat two fieldIndex slices into one.
func concatFieldIndexes(fieldIndexPath, fieldIndex []int) []int {
	fieldIndexes := make([]int, 0, len(fieldIndexPath)+len(fieldIndex))
	fieldIndexes = append(fieldIndexes, fieldIndexPath...)
	return append(fieldIndexes, fieldIndex...)
}
