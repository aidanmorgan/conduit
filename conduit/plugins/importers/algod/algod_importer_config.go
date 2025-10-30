package algodimporter

import "time"

//go:generate go run ../../../../cmd/conduit-docs/main.go ../../../../conduit-docs/
//go:generate go run ../../../../cmd/readme_config_includer/generator.go

//Name: conduit_importers_algod

// Config specific to the algod importer
type Config struct {
	// <code>mode</code> is the mode of operation of the algod importer.  It must be either <code>archival</code> or <code>follower</code>.
	Mode string `yaml:"mode"`
	// <code>netaddr</code> is the Algod network address. It must be either an <code>http</code> or <code>https</code> URL.
	NetAddr string `yaml:"netaddr"`
	// <code>token</code> is the Algod API endpoint token.
	Token string `yaml:"token"`
	// <code>catchup-config</code> is an optional set of parameters used to catchup an algod node in follower mode with the pipeline round on startup.
	CatchupConfig CatchupParams `yaml:"catchup-config"`
	// <code>enable-lead-sync</code> is a killswitch to enable/disable lead-based sync. When false, Conduit uses the original master branch logic even if lead-node-url is configured. Default is true when lead-node-url is configured.
	EnableLeadSync *bool `yaml:"enable-lead-sync"`
	// <code>lead-node-url</code> is the URL of the lead algod node to poll for latest round information. When configured, the follower node will be synced to the lead node's latest round.
	LeadNodeURL string `yaml:"lead-node-url"`
	// <code>lead-node-token</code> is the API token for the lead node. If not specified, defaults to the follower node's token.
	LeadNodeToken string `yaml:"lead-node-token"`
	// <code>lead-node-poll-interval</code> is how often to poll the lead node for status updates. Default is 500ms.
	LeadNodePollInterval time.Duration `yaml:"lead-node-poll-interval"`
	// <code>follower-catchup-timeout</code> is the initial wait time before checking if the lead has advanced during follower sync. Default is 5s.
	FollowerCatchupTimeout time.Duration `yaml:"follower-catchup-timeout"`
	// <code>follower-catchup-retry-interval</code> is how often to check if the follower has caught up to the target round. Default is 1s.
	FollowerCatchupRetryInterval time.Duration `yaml:"follower-catchup-retry-interval"`
	// <code>lead-resync-delay</code> is how long to wait before re-syncing when the lead advances during a sync operation. Default is 0s (immediate).
	LeadResyncDelay time.Duration `yaml:"lead-resync-delay"`
}

// CatchupParams provides information required to sync a follower node to the pipeline round
type CatchupParams struct {
	// <code>catchpoint</code> is the catchpoint used to run fast catchup on startup when your node is behind the current pipeline round.
	Catchpoint string `yaml:"catchpoint"`
	// <code>admin-token</code> is the algod admin API token.
	AdminToken string `yaml:"admin-token"`
}
