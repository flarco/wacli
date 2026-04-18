package main

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/spf13/cobra"
	appPkg "github.com/steipete/wacli/internal/app"
	"github.com/steipete/wacli/internal/daemon"
)

// allCategories lists every category except "history", which is opt-in due to payload size.
var allCategories = []string{
	"messages", "receipts", "connection", "calls", "presence",
	"groups", "appstate", "newsletters", "media", "security",
}

// knownCategories is allCategories + history + the special "all" keyword.
var knownCategories = map[string]bool{
	"messages":    true,
	"receipts":    true,
	"connection":  true,
	"calls":       true,
	"presence":    true,
	"groups":      true,
	"appstate":    true,
	"newsletters": true,
	"media":       true,
	"security":    true,
	"history":     true,
	"all":         true,
}

const defaultEvents = "messages,receipts,connection"

func newListenCmd(flags *rootFlags) *cobra.Command {
	var eventsFlag string
	var chatFilter string
	var fromFilter string
	var excludeSelf bool
	var raw bool
	var maxReconnect time.Duration

	cmd := &cobra.Command{
		Use:   "listen",
		Short: "Stream live WhatsApp events as JSONL on stdout",
		Long: `Stream live WhatsApp events as JSONL on stdout.

Each line is a JSON object of the form {"t":"<event>","ts":"<rfc3339>","d":{...}}.
Status messages are written to stderr.

Requires a prior 'wacli auth'. Acquires an exclusive lock on the store directory,
so it cannot run concurrently with 'wacli sync' on the same store.

Event categories: ` + strings.Join(allCategories, ", ") + `, history, all
(history is opt-in: it delivers large initial-sync batches).`,
		RunE: func(cmd *cobra.Command, args []string) error {
			categories, err := parseEventCategories(eventsFlag)
			if err != nil {
				return err
			}

			if daemonRunning(flags) {
				pid, _ := daemon.ReadPIDVersion(resolveStoreDir(flags))
				return fmt.Errorf("wacli listen is already running (pid %d) — stop it first", pid)
			}

			ctx, stop := signalContext()
			defer stop()

			a, lk, err := newApp(ctx, flags, true, false)
			if err != nil {
				return err
			}
			defer closeApp(a, lk)

			if err := a.EnsureAuthed(); err != nil {
				return err
			}

			srv, err := daemon.NewServer(a, a.StoreDir(), version)
			if err != nil {
				return err
			}
			defer srv.Close()
			go func() {
				if err := srv.Serve(ctx); err != nil {
					fmt.Fprintf(os.Stderr, "daemon server error: %v\n", err)
				}
			}()

			return a.Listen(ctx, appPkg.ListenOptions{
				Categories:    categories,
				ChatFilter:    strings.TrimSpace(chatFilter),
				FromFilter:    strings.TrimSpace(fromFilter),
				ExcludeSelf:   excludeSelf,
				Raw:           raw,
				MaxReconnect:  maxReconnect,
				PersistToDB:   true,
				DownloadMedia: false,
			})
		},
	}

	cmd.Flags().StringVarP(&eventsFlag, "events", "e", defaultEvents, "comma-separated event categories (or 'all')")
	cmd.Flags().StringVar(&chatFilter, "chat", "", "filter to a single chat JID")
	cmd.Flags().StringVar(&fromFilter, "from", "", "filter by sender JID")
	cmd.Flags().BoolVar(&excludeSelf, "exclude-self", false, "drop events where from_me=true")
	cmd.Flags().BoolVar(&raw, "raw", false, "emit raw whatsmeow event instead of normalized shape")
	cmd.Flags().DurationVar(&maxReconnect, "max-reconnect", 5*time.Minute, "give up reconnecting after this duration (0 = unlimited)")
	return cmd
}

func parseEventCategories(raw string) (map[string]bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		raw = defaultEvents
	}

	requested := map[string]bool{}
	for _, part := range strings.Split(raw, ",") {
		name := strings.ToLower(strings.TrimSpace(part))
		if name == "" {
			continue
		}
		if !knownCategories[name] {
			sorted := append([]string{}, allCategories...)
			sorted = append(sorted, "history", "all")
			sort.Strings(sorted)
			return nil, fmt.Errorf("unknown event category %q (known: %s)", name, strings.Join(sorted, ", "))
		}
		requested[name] = true
	}

	if requested["all"] {
		for _, c := range allCategories {
			requested[c] = true
		}
		delete(requested, "all")
		// history stays opt-in even under "all"
	}

	if len(requested) == 0 {
		return nil, fmt.Errorf("no event categories selected")
	}
	return requested, nil
}
