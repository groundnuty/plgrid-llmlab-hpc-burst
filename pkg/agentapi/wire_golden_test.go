package agentapi

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// The wire JSON of a single-Instance desired state, report and registration, pinned byte for byte from main before
// HBEP-259 phase 1's agent work (B1) added the several-Instance lists beside them: an agent or controller that knows
// only the single fields must see exactly today's bytes. Two populations per type: every field set (fillAll), so a
// renamed tag or a new field without omitempty changes the bytes; and the zero value, so a field that lost its
// omitempty shows. A missing golden file fails and prints the bytes to add, so the files are written from a run of
// the code they pin, before it changes (testdata/wire/).
func TestWireJSONIsUnchanged(t *testing.T) {
	desired := DesiredState{}
	fillAll(reflect.ValueOf(&desired).Elem(), "DesiredState", 0)
	report := Report{}
	fillAll(reflect.ValueOf(&report).Elem(), "Report", 0)
	reg := RegisterRequest{}
	fillAll(reflect.ValueOf(&reg).Elem(), "RegisterRequest", 0)
	// The fields added since the golden files were written stay unset in the full population: with them unset, the
	// bytes are today's. That each is omitted when unset is what the zero population's unchanged bytes show.
	desired.Instances, report.Instances, reg.Instances = nil, nil, false
	// B2's share and device (HBEP-259, phase 1): unset, as an unshared Instance's desired state carries them.
	desired.Instance.Launch.ShareBytes, desired.Instance.GPUIndex = 0, nil
	// The amendment's report fields (HBEP-259, phase 1, amended 2026-12-30): a listed Instance's wait and the reason
	// code of a refused restage's staging, unset, as a single Instance's report carries them.
	report.Instance.Waiting, report.Instance.Staging.Reason = nil, ""
	for name, v := range map[string]any{
		"desired-full": desired, "desired-zero": DesiredState{},
		"report-full": report, "report-zero": Report{},
		"register-full": reg, "register-zero": RegisterRequest{},
	} {
		got, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("%s: marshal: %v", name, err)
		}
		path := filepath.Join("testdata", "wire", name+".json")
		want, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("%s: no golden file (%v); its bytes are: GOLDEN %s %s", name, err, name, base64.StdEncoding.EncodeToString(got))
			continue
		}
		if !bytes.Equal(got, bytes.TrimRight(want, "\n")) {
			t.Errorf("%s: the wire JSON changed:\n got %s\nwant %s", name, got, want)
		}
	}
}

var wireTime = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// fillAll sets every exported field of v to a fixed non-zero value, recursively, deterministically.
func fillAll(v reflect.Value, path string, depth int) {
	if depth > 8 || !v.CanSet() {
		return
	}
	if v.Type() == reflect.TypeOf(time.Time{}) {
		v.Set(reflect.ValueOf(wireTime))
		return
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString("s-" + path)
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(7)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(7)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(1.5)
	case reflect.Pointer:
		p := reflect.New(v.Type().Elem())
		fillAll(p.Elem(), path, depth+1)
		v.Set(p)
	case reflect.Slice:
		s := reflect.MakeSlice(v.Type(), 1, 1)
		fillAll(s.Index(0), path+"[0]", depth+1)
		v.Set(s)
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		k := reflect.New(v.Type().Key()).Elem()
		fillAll(k, path+".key", depth+1)
		e := reflect.New(v.Type().Elem()).Elem()
		fillAll(e, path+".val", depth+1)
		m.SetMapIndex(k, e)
		v.Set(m)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				fillAll(v.Field(i), path+"."+v.Type().Field(i).Name, depth+1)
			}
		}
	}
}
