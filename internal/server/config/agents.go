package config

import (
	"fmt"

	"github.com/nathabonfim59/bamboo-raft/internal/agentcatalog"
)

// AgentsCatalogFileFlag names the setting of the operator's model catalog.
const AgentsCatalogFileFlag = "agents.catalog-file"

// Agents holds the agent settings (the -agents.* flags).
type Agents struct {
	// CatalogFile is the operator's model catalog (-agents.catalog-file); empty
	// when the server's embedded catalog is used.
	CatalogFile string
	// Catalog is the catalog the server uses: the file's content, checked at
	// start, or the embedded one. Never nil in a Config from Load.
	Catalog *agentcatalog.Catalog
}

// agentsFlags registers the -agents.* flags and returns the reader of their
// parsed values. A catalog file that cannot be read or breaks a rule refuses
// the start, with an error naming the file and the rule.
func agentsFlags(str func(name, def string) *string) func() (Agents, error) {
	file := str(AgentsCatalogFileFlag, "")
	return func() (Agents, error) {
		a := Agents{CatalogFile: *file}
		if a.CatalogFile == "" {
			a.Catalog = agentcatalog.Default()
			return a, nil
		}
		c, err := agentcatalog.Load(a.CatalogFile)
		if err != nil {
			return Agents{}, fmt.Errorf("config: %s: %w", AgentsCatalogFileFlag, err)
		}
		a.Catalog = c
		return a, nil
	}
}
