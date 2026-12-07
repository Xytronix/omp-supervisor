package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
)

func runFactoryComputerCommand(args []string, out, errOut io.Writer) int {
	usage := "usage: factory-computer list | get <name|id> | create <name> [--environment <id|name>] [--keep-when-idle] | resume <name|id> | reboot <name|id> | delete <name|id>"
	if len(args) == 0 {
		fmt.Fprintln(errOut, usage)
		return 2
	}
	client := newFactoryClientFromEnv()
	if !client.configured() {
		fmt.Fprintln(errOut, "factory-computer: set FACTORY_API_KEY or FACTORY_API_KEY_FILE")
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	result, err := factoryComputerOp(ctx, client, args[0], args[1:])
	if err != nil {
		fmt.Fprintf(errOut, "factory-computer: %v\n", err)
		if strings.HasPrefix(err.Error(), "usage") {
			fmt.Fprintln(errOut, usage)
			return 2
		}
		return 1
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	_ = enc.Encode(result)
	return 0
}

func factoryComputerOp(ctx context.Context, c *factoryClient, op string, args []string) (any, error) {
	one := func() (string, error) {
		if len(args) != 1 || args[0] == "" {
			return "", fmt.Errorf("usage: %s needs one computer name or id", op)
		}
		return args[0], nil
	}
	switch op {
	case "list":
		return c.listComputers(ctx)
	case "get":
		name, err := one()
		if err != nil {
			return nil, err
		}
		return c.lookupComputer(ctx, name)
	case "create":
		var name, env string
		keep := false
		for i := 0; i < len(args); i++ {
			switch args[i] {
			case "--environment":
				if i+1 >= len(args) {
					return nil, fmt.Errorf("usage: --environment needs a value")
				}
				env = args[i+1]
				i++
			case "--keep-when-idle":
				keep = true
			default:
				if name != "" || strings.HasPrefix(args[i], "-") {
					return nil, fmt.Errorf("usage: unexpected argument %q", args[i])
				}
				name = args[i]
			}
		}
		if name == "" {
			return nil, fmt.Errorf("usage: create needs a computer name")
		}
		envID, err := c.resolveEnvironment(ctx, env)
		if err != nil {
			return nil, err
		}
		return c.createComputer(ctx, factoryCreateComputerRequest{Name: name, Source: factoryComputerSource{Kind: "environment", EnvironmentID: envID, IsListed: true, KeepWhenIdle: keep}})
	case "resume", "reboot":
		name, err := one()
		if err != nil {
			return nil, err
		}
		comp, err := c.lookupComputer(ctx, name)
		if err != nil {
			return nil, err
		}
		mode := ""
		if op == "reboot" {
			mode = "reboot"
		}
		restarted, err := c.restartComputer(ctx, comp.ID, mode)
		if err != nil {
			return nil, err
		}
		return map[string]any{"id": comp.ID, "name": comp.Name, "wasRestarted": restarted}, nil
	case "delete":
		name, err := one()
		if err != nil {
			return nil, err
		}
		comp, err := c.lookupComputer(ctx, name)
		if err != nil {
			return nil, err
		}
		if err := c.deleteComputer(ctx, comp.ID); err != nil {
			return nil, err
		}
		return map[string]any{"id": comp.ID, "name": comp.Name, "deleted": true}, nil
	default:
		return nil, fmt.Errorf("usage: unknown operation %q", op)
	}
}
