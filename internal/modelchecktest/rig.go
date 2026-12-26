package modelchecktest

// The rig: a controller-runtime FAKE API seeded with a ModelDeployment, a ready Instance and its records (fixtures.go), the Reader a check is given over it (the fake
// behind an interceptor that writes down every read and refuses and writes down every write), and the fake front on a server of its own. What a run did to the API is read
// from the SAME fake client before and after, and from the calls its Reader saw; what it did to the front is read from the requests the front took.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kptr "k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// Scheme knows the kinds a check reads: the framework's and apps/v1's.
func Scheme(t testing.TB) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

// Opts say how a rig differs from the healthy one. Fault is the one fault of the dry case (the front's and the engine's, see Front, and the API's below).
//
// The API's faults, each a failure of one check alone: label-disagrees, record-id-differs, record-kind-wrong, identity-record-missing, record-name-differs,
// malformed-id, no-provider-label, kv-unset, kv-below-max-model-len, record-unread, record-max-model-len-low and not-ready.
type Opts struct {
	Fault string
	// Instances replaces the healthy ready Instance, when set.
	Instances []*v1alpha1.Instance
	// Extra objects are put in the API beside the rest.
	Extra []client.Object
	// Variant is the deployment of the fixtures' family the rig holds, Standard when nil.
	Variant *Variant
	// NoDeployment leaves the ModelDeployment out of the API; Deployment replaces it.
	NoDeployment bool
	Deployment   *v1alpha1.ModelDeployment
	// GetErr, when set, is asked before every Get: an error it returns is the call's answer, as an API server that is down or refusing gives one.
	GetErr func(obj client.Object, key client.ObjectKey) error
	// ListErr is the same for a List.
	ListErr func(list client.ObjectList) error
}

// Rig is one dry run's rig: the fake API and what it saw, the front, and the Reader.
type Rig struct {
	T *testing.T
	// Base is the fake client itself: the objects are read from it, before and after. Reader is the fake behind the interceptor that writes every call down: what a
	// check is given.
	Base   client.WithWatch
	Reader client.WithWatch
	Front  *Front
	// FrontURL is the front's origin, and Other the server a redirect points at, which takes nothing.
	FrontURL string
	Other    *httptest.Server

	mu     sync.Mutex
	reads  []string
	writes []string
}

func (r *Rig) read(s string) {
	r.mu.Lock()
	r.reads = append(r.reads, s)
	r.mu.Unlock()
}

func (r *Rig) write(s string) {
	r.mu.Lock()
	r.writes = append(r.writes, s)
	r.mu.Unlock()
}

// Reads are the API calls the Reader saw, as "Get ModelDeployment" and "List InstanceList in <namespace> by <selector>", in order.
func (r *Rig) Reads() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.reads...)
}

// Writes are the writes the Reader saw, each refused: none, when the run only reads.
func (r *Rig) Writes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.writes...)
}

// Kind is the kind of an object or a list, by its Go type.
func Kind(o any) string { return reflect.TypeOf(o).Elem().Name() }

// NewRig makes a rig. It is cleaned up when the test ends.
func NewRig(t *testing.T, o Opts) *Rig {
	t.Helper()
	r := &Rig{T: t}
	v := Standard
	if o.Variant != nil {
		v = *o.Variant
	}
	in := v.Instance(InstanceName, InstanceUID, v1alpha1.InstanceReady)
	rec := VerificationRecord(MaxModelLen)
	idrec := v.IdentityRecord()
	switch o.Fault {
	case "label-disagrees":
		in.Labels[v1alpha1.LabelDeploymentID] = OtherDisplay
	case "record-id-differs":
		idrec.Labels[v1alpha1.LabelDeploymentID] = OtherDisplay
	case "record-kind-wrong":
		idrec.Labels[v1alpha1.LabelRecord] = v1alpha1.RecordVerification
	case "identity-record-missing":
		idrec = nil
	case "record-name-differs":
		in.Spec.IdentityRecord = "id-" + OtherDisplay
	case "malformed-id":
		in.Spec.DeploymentID = "not-a-deployment-id"
	case "no-provider-label":
		delete(in.Labels, v1alpha1.LabelProvider)
	case "kv-unset":
		in.Status.KVCacheTokens = nil
	case "kv-below-max-model-len":
		in.Status.KVCacheTokens = kptr.To(int64(100000))
	case "record-unread":
		in.Status.VerificationRecord = ""
	case "record-max-model-len-low":
		rec = VerificationRecord(32768)
	case "not-ready":
		in.Status.ReadyTime = nil
	}
	var objs []client.Object
	objs = append(objs, rec)
	if idrec != nil {
		objs = append(objs, idrec)
	}
	if !o.NoDeployment {
		md := v.Deployment()
		if o.Deployment != nil {
			md = o.Deployment
		}
		objs = append(objs, md)
	}
	if o.Instances != nil {
		for _, x := range o.Instances {
			objs = append(objs, x.DeepCopy()) // the fake stamps what it is given: each rig takes its own copy
		}
	} else {
		objs = append(objs, in)
	}
	for _, x := range o.Extra {
		objs = append(objs, x.DeepCopyObject().(client.Object))
	}
	r.Base = fake.NewClientBuilder().WithScheme(Scheme(t)).WithObjects(objs...).Build()

	// The Reader is the fake behind an interceptor that writes down every read and every write, and refuses a write: a check that wrote would fail here, and the write
	// is seen by the lists too.
	refuse := func(what string) error {
		r.write(what)
		return errors.New("a write was refused by the dry run's API: " + what)
	}
	r.Reader = interceptor.NewClient(r.Base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			r.read(fmt.Sprintf("Get %s", Kind(obj)))
			if o.GetErr != nil {
				if err := o.GetErr(obj, key); err != nil {
					return err
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			var lo client.ListOptions
			lo.ApplyOptions(opts)
			sel := ""
			if lo.LabelSelector != nil {
				sel = lo.LabelSelector.String()
			}
			r.read(fmt.Sprintf("List %s in %s by %s", Kind(list), lo.Namespace, sel))
			if o.ListErr != nil {
				if err := o.ListErr(list); err != nil {
					return err
				}
			}
			return c.List(ctx, list, opts...)
		},
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			return refuse("Create")
		},
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return refuse("Update")
		},
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return refuse("Patch")
		},
		Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
			return refuse("Delete")
		},
		DeleteAllOf: func(context.Context, client.WithWatch, client.Object, ...client.DeleteAllOfOption) error {
			return refuse("DeleteAllOf")
		},
		SubResource: func(c client.WithWatch, sub string) client.SubResourceClient {
			r.write("SubResource " + sub)
			return c.SubResource(sub)
		},
	})

	r.Other = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		t.Errorf("a request reached the server a redirect pointed at: %s %s", req.Method, req.URL.Path)
	}))
	t.Cleanup(r.Other.Close)
	r.Front = &Front{T: t, Fault: o.Fault, Other: r.Other.URL, Display: v.Display()}
	srv := httptest.NewServer(r.Front)
	t.Cleanup(srv.Close)
	r.FrontURL = srv.URL
	return r
}

// Snapshot is every object of the kinds the rig holds, as the fake client itself has them (never through the interceptor): their JSON, resourceVersions included, so
// an update, a create or a delete of any of them is a different snapshot. Allocations are listed too, which a check never reads, so that one it made would show.
func (r *Rig) Snapshot() []byte {
	r.T.Helper()
	ctx := context.Background()
	var out bytes.Buffer
	for _, l := range []client.ObjectList{&v1alpha1.ModelDeploymentList{}, &v1alpha1.InstanceList{}, &v1alpha1.AllocationList{}, &v1alpha1.ProviderList{}, &appsv1.ControllerRevisionList{}} {
		if err := r.Base.List(ctx, l); err != nil {
			r.T.Fatal(err)
		}
		b, err := json.Marshal(l)
		if err != nil {
			r.T.Fatal(err)
		}
		out.Write(b)
		out.WriteByte('\n')
	}
	return out.Bytes()
}
