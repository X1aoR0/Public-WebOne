package clickhouse

import (
	"reflect"
)

type slicePtr struct {
	value reflect.Value
}

func reflectSlicePtr(dest any) slicePtr {
	value := reflect.ValueOf(dest)
	if value.Kind() != reflect.Pointer || value.Elem().Kind() != reflect.Slice {
		panic("dest must be pointer to slice")
	}
	return slicePtr{value: value.Elem()}
}

func (s slicePtr) newElem() any {
	return reflect.New(s.value.Type().Elem()).Interface()
}

func (s slicePtr) appendElem(item any) {
	s.value.Set(reflect.Append(s.value, reflect.ValueOf(item).Elem()))
}
