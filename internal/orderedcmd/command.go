// Package orderedcmd exposes offline backup inspection and head export.
package orderedcmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/rclone/rclone/cmd"
	"github.com/rclone/rclone/cmd/serve/s3/ordered"
	"github.com/rclone/rclone/fs"
	"github.com/spf13/cobra"
)

func init() {
	group := &cobra.Command{Use: "ordered", Short: "Inspect an immutable ordered backup or export its current root/header"}
	for _, name := range []string{"inspect", "export-heads"} {
		name := name
		var root, output string
		command := &cobra.Command{Use: name + " remote:", Short: "Select the greatest completed checkpoint; export requires stopped publication", RunE: func(command *cobra.Command, args []string) error {
			if len(args) != 1 {
				return errors.New("exactly one backend remote is required")
			}
			if root == "" {
				return errors.New("--root is required")
			}
			remote, e := fs.NewFs(context.Background(), args[0])
			if e != nil {
				return e
			}
			var selected ordered.Checkpoint
			if name == "export-heads" {
				if output == "" {
					return errors.New("--output must name a new directory")
				}
				selected, e = ordered.ExportHeads(context.Background(), remote, root, output)
			} else {
				selected, e = ordered.LatestCheckpoint(context.Background(), remote, root)
			}
			if e != nil {
				return e
			}
			data, e := json.MarshalIndent(selected, "", "  ")
			if e != nil {
				return e
			}
			_, e = fmt.Fprintln(os.Stdout, string(data))
			return e
		}}
		command.Flags().StringVar(&root, "root", "", "Logical root including bucket/prefix/namespace/root")
		if name == "export-heads" {
			command.Flags().StringVar(&output, "output", "", "New local directory for selected heads; immutable data is copied separately")
		}
		group.AddCommand(command)
	}
	cmd.Root.AddCommand(group)
}
