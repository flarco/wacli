package main

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"github.com/steipete/wacli/internal/out"
)

func newMediaCmd(flags *rootFlags) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "media",
		Short: "Media download",
	}
	cmd.AddCommand(newMediaDownloadCmd(flags))
	return cmd
}

func newMediaDownloadCmd(flags *rootFlags) *cobra.Command {
	var chat string
	var id string
	var outputPath string

	cmd := &cobra.Command{
		Use:   "download",
		Short: "Download media for a message",
		RunE: func(cmd *cobra.Command, args []string) error {
			if chat == "" || id == "" {
				return fmt.Errorf("--chat and --id are required")
			}

			ctx, cancel := withTimeout(context.Background(), flags)
			defer cancel()

			backend, err := resolveBackend(ctx, flags, true, false)
			if err != nil {
				return err
			}
			defer backend.Close()

			res, err := backend.MediaDownload(ctx, chat, id, outputPath)
			if err != nil {
				return err
			}

			resp := map[string]any{
				"chat":          res.Chat,
				"id":            res.ID,
				"path":          res.Path,
				"bytes":         res.Bytes,
				"media_type":    res.MediaType,
				"mime_type":     res.MimeType,
				"downloaded":    res.Downloaded,
				"downloaded_at": res.DownloadedAt,
			}
			if flags.asJSON {
				return out.WriteJSON(os.Stdout, resp)
			}
			fmt.Fprintf(os.Stdout, "%s (%d bytes)\n", res.Path, res.Bytes)
			return nil
		},
	}

	cmd.Flags().StringVar(&chat, "chat", "", "chat JID")
	cmd.Flags().StringVar(&id, "id", "", "message ID")
	cmd.Flags().StringVar(&outputPath, "output", "", "output file or directory (default: store media dir)")
	_ = cmd.MarkFlagRequired("chat")
	_ = cmd.MarkFlagRequired("id")
	return cmd
}
