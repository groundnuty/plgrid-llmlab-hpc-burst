package modelcheck

// The Hub read of the recompute (recompute.go): the checkpoint's chat-template files at its pinned revision, only when the spec has no template of its own. It
// reads as the controller reads them (internal/lifecycle's HubSource over pkg/hubfiles, with the same limits), with one difference in what it fetches: the
// controller lists the checkpoint with Client.Files, which downloads and hashes EVERY file that is not in LFS to get the entries Client.TemplateSources
// wants, and a check has no use for those hashes (the identity record holds the file list). So it reads each of the three files that can hold a template with
// Client.Content, which lists the tree and downloads the one file, and the files it does not name are never downloaded. The tests hold the two ways to the same
// template for the same Hub (hub_test.go). It is its own file, with its own guard rule: it makes no HTTP request of its own (pkg/hubfiles does), and the
// attach-mode world's one HTTP client and one kind of request stay in attach.go.

import (
	"context"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/deploymentid"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/hubfiles"
)

// The checkpoint-root files that can hold a chat template (HBEP-3, Deployment ID), as pkg/hubfiles' TemplateSources reads them.
const (
	jinjaTemplatePath   = "chat_template.jinja"
	jsonTemplatePath    = "chat_template.json"
	tokenizerConfigPath = "tokenizer_config.json"
)

// HubReadCap bounds the whole read of a checkpoint's template files, its listings and downloads together, whatever hubfiles' own timeout per request is (five minutes
// each, and a read makes up to three listings and three downloads): the attach row's timeout stands over AttachWorstCase, which holds this cap.
const HubReadCap = 5 * time.Minute

// hubReadCap is HubReadCap, as a variable only so that a test can shorten it.
var hubReadCap = HubReadCap

// HubTemplates reads a checkpoint's chat-template files from the Hub. BaseURL is the Hub's origin ("" is the Hub itself; a test gives a loopback fake's) and
// TokenFile a file of mode 600 that holds the Hub token, for a gated checkpoint ("" reads anonymously).
type HubTemplates struct {
	BaseURL   string
	TokenFile string
}

// TemplateSources reads the files of cp at its pinned revision. A file the tree does not list is absent (a nil field); a file that is empty is present (a
// non-nil empty one), which the resolver tells apart; any other failure, the listing's or a download's or a file that is not valid UTF-8, fails the whole call.
func (h HubTemplates) TemplateSources(ctx context.Context, cp v1alpha1.CheckpointSpec) (deploymentid.TemplateSources, error) {
	ctx, cancel := context.WithTimeout(ctx, hubReadCap)
	defer cancel()
	c, err := hubfiles.New(hubfiles.Config{BaseURL: h.BaseURL, TokenFile: h.TokenFile})
	if err != nil {
		return deploymentid.TemplateSources{}, err
	}
	var src deploymentid.TemplateSources
	for _, path := range []string{jinjaTemplatePath, jsonTemplatePath, tokenizerConfigPath} {
		data, err := c.Content(ctx, cp.Repository, cp.Revision, path)
		switch {
		case errors.Is(err, hubfiles.ErrNoSuchFile):
			continue
		case err != nil:
			return deploymentid.TemplateSources{}, err
		}
		switch path {
		case jinjaTemplatePath:
			if !utf8.Valid(data) {
				return deploymentid.TemplateSources{}, fmt.Errorf("%w: %s is not valid UTF-8", deploymentid.ErrInvalid, path)
			}
			text := string(data)
			src.Jinja = &text
		case jsonTemplatePath:
			src.ChatTemplateJSON = data
		case tokenizerConfigPath:
			src.TokenizerConfig = data
		}
	}
	return src, nil
}
