package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"

	"github.com/shali/dtq/broker"
	"github.com/shali/dtq/internal/clock"
)

var redisAddr string

func newBroker() broker.Broker {
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	return broker.NewRedisBroker(broker.Config{
		Redis:      rdb,
		Clock:      clock.Real{},
		VisTimeout: 30 * time.Second,
		BaseBack:   1 * time.Second,
	})
}

func NewRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "dtq",
		Short: "Distributed Task Queue CLI",
	}
	root.PersistentFlags().StringVar(&redisAddr, "redis", "localhost:6379", "Redis address")

	root.AddCommand(depthsCmd(), peekDeadCmd(), requeueCmd(), purgeCmd(), statusCmd())
	return root
}

func depthsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "depths",
		Short: "Show queue depths by state",
		RunE: func(cmd *cobra.Command, args []string) error {
			b := newBroker()
			d, err := b.Depths(context.Background())
			if err != nil {
				return err
			}
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(d)
		},
	}
}

func peekDeadCmd() *cobra.Command {
	var n int64
	cmd := &cobra.Command{
		Use:   "peek-dead",
		Short: "Peek at dead-letter queue",
		RunE: func(cmd *cobra.Command, args []string) error {
			b := newBroker()
			ids, err := b.PeekDead(context.Background(), n)
			if err != nil {
				return err
			}
			for _, id := range ids {
				fmt.Println(id)
			}
			return nil
		},
	}
	cmd.Flags().Int64VarP(&n, "limit", "n", 10, "max items to peek")
	return cmd
}

func requeueCmd() *cobra.Command {
	var n int64
	cmd := &cobra.Command{
		Use:   "requeue-dead",
		Short: "Requeue jobs from dead-letter back to ready",
		RunE: func(cmd *cobra.Command, args []string) error {
			b := newBroker()
			moved, err := b.RequeueFromDead(context.Background(), n)
			if err != nil {
				return err
			}
			fmt.Printf("requeued %d jobs\n", moved)
			return nil
		},
	}
	cmd.Flags().Int64VarP(&n, "limit", "n", 100, "max items to requeue")
	return cmd
}

func purgeCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "purge [ready|delayed|dead]",
		Short: "Purge all jobs in the given state",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			b := newBroker()
			return b.Purge(context.Background(), args[0])
		},
	}
}

func statusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status <job-id>",
		Short: "Get job status",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			b := newBroker()
			job, err := b.GetJob(context.Background(), args[0])
			if err == broker.ErrNotFound {
				return fmt.Errorf("job %s not found", args[0])
			}
			if err != nil {
				return err
			}
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(map[string]interface{}{
				"id":           job.ID,
				"state":        job.State,
				"attempts":     job.Attempts,
				"max_attempts": job.MaxAttempts,
				"last_err":     job.LastErr,
				"priority":     job.Priority,
				"created_at":   job.CreatedAt,
			})
		},
	}
}
