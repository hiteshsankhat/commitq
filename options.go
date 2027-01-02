package commitq

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultQueue       = "default"
	defaultMaxAttempts = 10
)

// Length limits in bytes. Together they keep index entries below PostgreSQL's
// limit of about 2,700 bytes.
const (
	maxQueueLength     = 255
	maxKindLength      = 255
	maxUniqueKeyLength = 1000
)

// Options holds the optional settings for one job. The zero value is valid and
// uses the default for every setting.
type Options struct {
	// Queue is the queue the job waits in, up to 255 bytes. The default is
	// "default".
	Queue string

	// Priority decides the order within a queue. Higher numbers run first.
	// The default is 0.
	Priority int16

	// RunAt is the earliest time the job can start. The default is now,
	// according to the database clock.
	RunAt time.Time

	// MaxAttempts is how many times the job can run before it becomes dead.
	// The default is 10, which gives about 8.5 minutes of retry delays in
	// total. Use more if the job must survive longer outages.
	MaxAttempts int

	// UniqueKey prevents duplicates. While a job with the same queue, kind and
	// key is waiting or running, another one is not created. It can be up to
	// 1,000 bytes, so hash longer values. The default is no key, which allows
	// duplicates.
	UniqueKey string
}

// insertParams holds checked values that are ready to insert.
type insertParams struct {
	queue       string
	kind        string
	payload     []byte
	priority    int16
	maxAttempts int
	runAt       *time.Time // nil means now, from the database clock
	uniqueKey   *string    // nil means no unique key
}

// newInsertParams checks the input and applies the defaults.
//
// It catches bad input before any SQL runs, because a failed statement would
// break the caller's transaction.
func newInsertParams(args JobArgs, opts Options) (insertParams, error) {
	if args == nil {
		return insertParams{}, errors.New("job args must not be nil")
	}
	kind := args.Kind()
	if kind == "" {
		return insertParams{}, errors.New("job kind must not be empty")
	}
	if err := validateText("job kind", kind, maxKindLength); err != nil {
		return insertParams{}, err
	}
	if err := validateText("queue", opts.Queue, maxQueueLength); err != nil {
		return insertParams{}, err
	}
	if err := validateText("unique key", opts.UniqueKey, maxUniqueKeyLength); err != nil {
		return insertParams{}, err
	}
	if opts.MaxAttempts < 0 {
		return insertParams{}, fmt.Errorf("max attempts must not be negative, got %d", opts.MaxAttempts)
	}

	payload, err := json.Marshal(args)
	if err != nil {
		return insertParams{}, fmt.Errorf("encode %s args as JSON: %w", kind, err)
	}
	// A nil pointer passes the nil check above but is encoded as null.
	if string(payload) == "null" {
		return insertParams{}, fmt.Errorf("%s args must not be null", kind)
	}

	params := insertParams{
		queue:       cmp.Or(opts.Queue, defaultQueue),
		kind:        kind,
		payload:     payload,
		priority:    opts.Priority,
		maxAttempts: cmp.Or(opts.MaxAttempts, defaultMaxAttempts),
	}
	if !opts.RunAt.IsZero() {
		params.runAt = &opts.RunAt
	}
	if opts.UniqueKey != "" {
		params.uniqueKey = &opts.UniqueKey
	}
	return params, nil
}

// validateText checks that PostgreSQL can store and index value.
func validateText(name, value string, maxLength int) error {
	if len(value) > maxLength {
		return fmt.Errorf("%s must be at most %d bytes, got %d", name, maxLength, len(value))
	}
	if !utf8.ValidString(value) {
		return fmt.Errorf("%s must be valid UTF-8", name)
	}
	if strings.ContainsRune(value, 0) {
		return fmt.Errorf("%s must not contain a zero byte", name)
	}
	return nil
}
