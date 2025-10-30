package algodimporter

import (
	"bufio"
	"context"
	_ "embed" // used to embed config
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"

	"github.com/algorand/go-algorand-sdk/v2/client/v2/algod"
	"github.com/algorand/go-algorand-sdk/v2/client/v2/common"
	"github.com/algorand/go-algorand-sdk/v2/client/v2/common/models"
	"github.com/algorand/go-algorand-sdk/v2/encoding/json"
	"github.com/algorand/go-algorand-sdk/v2/encoding/msgpack"
	sdk "github.com/algorand/go-algorand-sdk/v2/types"

	"github.com/algorand/conduit/conduit/data"
	"github.com/algorand/conduit/conduit/plugins"
	"github.com/algorand/conduit/conduit/plugins/importers"
)

const (
	// PluginName to use when configuring.
	PluginName      = "algod"
	archivalModeStr = "archival"
	followerModeStr = "follower"
)

const (
	archivalMode = iota
	followerMode
)

var (
	waitForRoundTimeout = 30 * time.Second
)

const catchpointsURL = "https://algorand-catchpoints.s3.us-east-2.amazonaws.com/consolidated/%s_catchpoints.txt"

// leadNodeState holds the lead node's current round and the timestamp when it was last updated
type leadNodeState struct {
	Round     uint64
	Timestamp time.Time
}

type algodImporter struct {
	aclient *algod.Client
	logger  *logrus.Logger
	cfg     Config
	ctx     context.Context
	cancel  context.CancelFunc
	mode    int
	genesis *sdk.Genesis

	// Lead node sync fields (only used when LeadNodeURL is configured)
	leadClient    *algod.Client
	leadState     atomic.Value      // stores leadNodeState
	pollingCtx    context.Context   // context for background goroutine
	pollingCancel context.CancelFunc // cancel function for background goroutine
	pollingWg     sync.WaitGroup    // wait group for background goroutine
}

// isLeadBasedSyncEnabled returns true if lead-based sync is enabled for this importer
func (algodImp *algodImporter) isLeadBasedSyncEnabled() bool {
	return algodImp.mode == followerMode && algodImp.leadClient != nil && algodImp.cfg.EnableLeadSync != nil && *algodImp.cfg.EnableLeadSync
}

//go:embed sample.yaml
var sampleConfig string

var algodImporterMetadata = plugins.Metadata{
	Name:         PluginName,
	Description:  "Importer for fetching blocks from an algod REST API.",
	Deprecated:   false,
	SampleConfig: sampleConfig,
}

func (algodImp *algodImporter) OnComplete(input data.BlockData) error {
	if algodImp.mode == followerMode {
		// Calculate next round (traditional behavior)
		nextRound := input.Round() + 1

		// If lead-based sync is enabled, cap at lead's current round
		if algodImp.isLeadBasedSyncEnabled() {
			state := algodImp.leadState.Load().(leadNodeState)
			leadRound := state.Round

			// Sync to nextRound, but don't go beyond what the lead has
			syncRound := nextRound
			if syncRound > leadRound {
				syncRound = leadRound
				algodImp.logger.Tracef("importer algod.OnComplete() capping sync from %d to lead round %d", nextRound, leadRound)
			}

			_, err := algodImp.aclient.SetSyncRound(syncRound).Do(algodImp.ctx)
			algodImp.logger.Tracef("importer algod.OnComplete(BlockData) called SetSyncRound(syncRound=%d, lead=%d) err: %v", syncRound, leadRound, err)
			return err
		}

		// Fall back to old behavior if no lead client configured
		_, err := algodImp.aclient.SetSyncRound(nextRound).Do(algodImp.ctx)
		algodImp.logger.Tracef("importer algod.OnComplete(BlockData) called SetSyncRound(syncRound=%d) err: %v", nextRound, err)
		return err
	}

	return nil
}

func (algodImp *algodImporter) Metadata() plugins.Metadata {
	return algodImporterMetadata
}

// package-wide init function
func init() {
	importers.Register(PluginName, importers.ImporterConstructorFunc(func() importers.Importer {
		return &algodImporter{}
	}))
}

func parseCatchpointRound(catchpoint string) (round sdk.Round, err error) {
	parts := strings.Split(catchpoint, "#")
	if len(parts) != 2 {
		err = fmt.Errorf("unable to parse catchpoint, invalid format: %s", catchpoint)
		return
	}
	uiRound, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return
	}
	round = sdk.Round(uiRound)
	return
}

func (algodImp *algodImporter) startCatchpointCatchup(catchpoint string) error {
	// Run catchpoint catchup
	client, err := common.MakeClient(algodImp.cfg.NetAddr, "X-Algo-API-Token", algodImp.cfg.CatchupConfig.AdminToken)
	if err != nil {
		return fmt.Errorf("received unexpected error creating catchpoint client: %w", err)
	}
	var resp string
	err = client.Post(
		algodImp.ctx,
		&resp,
		fmt.Sprintf("/v2/catchup/%s", common.EscapeParams(catchpoint)...),
		nil,
		nil,
		nil,
	)
	if err != nil {
		return fmt.Errorf("POST /v2/catchup/%s received unexpected error: %w", catchpoint, err)
	}
	return nil
}

func (algodImp *algodImporter) monitorCatchpointCatchup() error {
	// Delay is the time to wait for catchup service startup
	var delay = 5 * time.Second
	start := time.Now()
	// Report progress periodically while waiting for catchup to complete
	running := true
	for running {
		select {
		case <-time.After(delay):
		case <-algodImp.ctx.Done():
			return algodImp.ctx.Err()
		}
		stat, err := algodImp.aclient.Status().Do(algodImp.ctx)
		algodImp.logger.Tracef("importer algod.monitorCatchpointCatchup() called Status() err: %v", err)
		if err != nil {
			return fmt.Errorf("received unexpected error getting node status: %w", err)
		}
		running = stat.Catchpoint != ""
		switch {
		case !running:
			// break out of loop
		case stat.CatchpointAcquiredBlocks > 0:
			algodImp.logger.Infof("catchup phase Acquired Blocks: %d / %d", stat.CatchpointAcquiredBlocks, stat.CatchpointTotalBlocks)
		// VerifiedKvs are not shown because kv verification appears to be interleaved with account verification
		case stat.CatchpointVerifiedAccounts > 0:
			algodImp.logger.Infof("catchup phase Verified Accounts: %d / %d", stat.CatchpointVerifiedAccounts, stat.CatchpointTotalAccounts)
		case stat.CatchpointProcessedKvs > 0:
			algodImp.logger.Infof("catchup phase Processed KVs: %d / %d", stat.CatchpointProcessedKvs, stat.CatchpointTotalKvs)
		case stat.CatchpointProcessedAccounts > 0:
			algodImp.logger.Infof("catchup phase Processed Accounts: %d / %d", stat.CatchpointProcessedAccounts, stat.CatchpointTotalAccounts)
		default:
			// Todo: We should expose catchupService.VerifiedBlocks via the NodeStatusResponse
			algodImp.logger.Infof("catchup phase Verified Blocks")
		}

	}

	algodImp.logger.Infof("Catchpoint catchup finished in %s", time.Since(start))
	return nil
}

func getMissingCatchpointLabel(URL string, nextRound uint64) (string, error) {
	resp, err := http.Get(URL)
	if err != nil {
		return "", err
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("failed to read catchpoint label response: %w", err)
	}

	if resp.StatusCode != 200 {
		return "", fmt.Errorf("failed to lookup catchpoint label list (%d): %s", resp.StatusCode, string(body))
	}

	// look for best match without going over
	var label string
	labels := string(body)
	scanner := bufio.NewScanner(strings.NewReader(labels))
	for scanner.Scan() && scanner.Text() != "" {
		line := scanner.Text()
		round, err := parseCatchpointRound(line)
		if err != nil {
			return "", err
		}
		if uint64(round) > nextRound {
			break
		}
		label = line
	}

	if label == "" {
		return "", fmt.Errorf("no catchpoint label found for round %d at: %s", nextRound, URL)
	}

	return label, nil
}

// checkRounds to see if catchup is needed, an error is returned if a bad state
// is detected.
func checkRounds(logger *logrus.Logger, catchpointRound, nodeRound, targetRound uint64) (bool, error) {
	// Make sure catchpoint round is not in the future
	canCatchup := catchpointRound <= targetRound
	mustCatchup := targetRound < nodeRound
	shouldCatchup := nodeRound < catchpointRound

	msg := fmt.Sprintf("Node round %d, target round %d, catchpoint round %d", nodeRound, targetRound, catchpointRound)

	if canCatchup && mustCatchup {
		logger.Infof("Catchup required, node round ahead of target round. %s.", msg)
		return true, nil
	}

	if canCatchup && shouldCatchup {
		logger.Infof("Catchup requested. %s.", msg)
		return true, nil
	}

	if !canCatchup && mustCatchup {
		err := fmt.Errorf("node round %d and catchpoint round %d are ahead of target round %d", nodeRound, catchpointRound, targetRound)
		logger.Errorf("Catchup required but no valid catchpoint available, %s.", err.Error())
		return false, err
	}

	logger.Infof("No catchup required. %s.", msg)
	return false, nil
}

func (algodImp *algodImporter) needsCatchup(targetRound uint64) bool {
	if algodImp.mode == followerMode && targetRound != 0 {
		// If we are in follower mode, check if the round delta is available.
		_, err := algodImp.getDelta(targetRound)
		if err != nil {
			algodImp.logger.Infof("State Delta for round %d is unavailable on the configured node. Fast catchup is requested. API Response: %s", targetRound, err)
		}
		return err != nil
	}

	// Otherwise just check if the block is available.
	_, err := algodImp.aclient.Block(targetRound).Do(algodImp.ctx)
	algodImp.logger.Tracef("importer algod.needsCatchup() called Block(targetRound=%d) err: %v", targetRound, err)
	if err != nil {
		algodImp.logger.Infof("Block for round %d is unavailable on the configured node. Fast catchup is requested. API Response: %s", targetRound, err)
	}
	// If the block is not available, we must catchup.
	return err != nil
}

// catchupNode facilitates catching up via fast catchup, or waiting for the
// node to slow catchup.
func (algodImp *algodImporter) catchupNode(network string, targetRound uint64) error {
	if !algodImp.needsCatchup(targetRound) {
		algodImp.logger.Infof("No catchup required to reach round %d", targetRound)
		return nil
	}

	algodImp.logger.Infof("Catchup required to reach round %d", targetRound)

	catchpoint := ""

	// If there is an admin token, look for a catchpoint to use.
	if algodImp.cfg.CatchupConfig.AdminToken != "" {
		if algodImp.cfg.CatchupConfig.Catchpoint != "" {
			catchpoint = algodImp.cfg.CatchupConfig.Catchpoint
		} else {
			URL := fmt.Sprintf(catchpointsURL, network)
			var err error
			catchpoint, err = getMissingCatchpointLabel(URL, targetRound)
			if err != nil {
				// catchpoints are only available for past 6 months.
				// This case handles the scenario where the catchpoint is not available.
				algodImp.logger.Warnf("unable to lookup catchpoint: %s", err)
			}
		}
	}

	if catchpoint != "" {
		cpRound, err := parseCatchpointRound(catchpoint)
		if err != nil {
			return err
		}

		// Get the node status.
		nStatus, err := algodImp.aclient.Status().Do(algodImp.ctx)
		algodImp.logger.Tracef("importer algod.catchupNode() called Status() err: %v", err)
		if err != nil {
			return fmt.Errorf("received unexpected error failed to get node status: %w", err)
		}

		if runCatchup, err := checkRounds(algodImp.logger, uint64(cpRound), nStatus.LastRound, targetRound); !runCatchup || err != nil {
			return err
		}
		algodImp.logger.Infof("Starting catchpoint catchup with label %s", catchpoint)

		err = algodImp.startCatchpointCatchup(catchpoint)
		if err != nil {
			return err
		}

		// Wait for algod to catchup
		err = algodImp.monitorCatchpointCatchup()
		if err != nil {
			return err
		}
	}

	// Set the sync round after fast-catchup in case the node round is ahead of the target round.
	// Trying to set it before would cause an error.
	if algodImp.mode == followerMode {
		// Set the sync round to the round provided by initProvider
		_, err := algodImp.aclient.SetSyncRound(targetRound).Do(algodImp.ctx)
		algodImp.logger.Tracef("importer algod.catchupNode() called SetSyncRound(targetRound=%d) err: %v", targetRound, err)
		if err != nil {
			return fmt.Errorf("received unexpected error setting sync round (%d): %w", targetRound, err)
		}
	}

	status, err := algodImp.aclient.StatusAfterBlock(targetRound).Do(algodImp.ctx)
	algodImp.logger.Tracef("importer algod.catchupNode() called StatusAfterBlock(targetRound=%d) err: %v", targetRound, err)
	if err != nil {
		err = fmt.Errorf("received unexpected error (StatusAfterBlock) waiting for node to catchup: %w", err)
	}
	if status.LastRound < targetRound {
		err = fmt.Errorf("received unexpected error (StatusAfterBlock) waiting for node to catchup: did not reach expected round %d != %d", status.LastRound, targetRound)
	}
	return err
}

func (algodImp *algodImporter) Init(ctx context.Context, initProvider data.InitProvider, cfg plugins.PluginConfig, logger *logrus.Logger) error {
	algodImp.ctx, algodImp.cancel = context.WithCancel(ctx)
	algodImp.logger = logger
	err := cfg.UnmarshalConfig(&algodImp.cfg)
	if err != nil {
		return fmt.Errorf("connect failure in unmarshalConfig: %v", err)
	}

	// To support backwards compatibility with the daemon we default to archival mode
	if algodImp.cfg.Mode == "" {
		algodImp.cfg.Mode = archivalModeStr
	}

	switch algodImp.cfg.Mode {
	case archivalModeStr:
		algodImp.mode = archivalMode
	case followerModeStr:
		algodImp.mode = followerMode
	default:
		return fmt.Errorf("algod importer was set to a mode (%s) that wasn't supported", algodImp.cfg.Mode)
	}

	var client *algod.Client
	u, err := url.Parse(algodImp.cfg.NetAddr)
	if err != nil {
		return err
	}

	if u.Scheme != "http" && u.Scheme != "https" {
		algodImp.cfg.NetAddr = "http://" + algodImp.cfg.NetAddr
		algodImp.logger.Infof("Algod Importer added http prefix to NetAddr: %s", algodImp.cfg.NetAddr)
	}
	client, err = algod.MakeClient(algodImp.cfg.NetAddr, algodImp.cfg.Token)
	if err != nil {
		return err
	}
	algodImp.aclient = client
	genesisResponse, err := algodImp.aclient.GetGenesis().Do(algodImp.ctx)
	if err != nil {
		return err
	}

	if reflect.DeepEqual(genesisResponse, models.Genesis{}) {
		return fmt.Errorf("unable to fetch genesis file from API at %s", algodImp.cfg.NetAddr)
	}

	genesis := sdk.Genesis{
		SchemaID:    genesisResponse.Id,
		Network:     genesisResponse.Network,
		Proto:       genesisResponse.Proto,
		Allocation:  make([]sdk.GenesisAllocation, len(genesisResponse.Alloc)),
		RewardsPool: genesisResponse.Rwd,
		FeeSink:     genesisResponse.Fees,
		Timestamp:   int64(genesisResponse.Timestamp),
		Comment:     genesisResponse.Comment,
		DevMode:     genesisResponse.Devmode,
	}

	// Convert allocations
	for i, alloc := range genesisResponse.Alloc {
		var state sdk.Account
		stateBytes := json.Encode(alloc.State)
		if stateBytes == nil {
			return fmt.Errorf("error converting allocation state for address %s: %w", alloc.Addr, err)
		}
		err = json.LenientDecode(stateBytes, &state)
		if err != nil {
			return fmt.Errorf("error unmarshaling allocation state: %w", err)
		}
		genesis.Allocation[i] = sdk.GenesisAllocation{
			Address: alloc.Addr,
			Comment: alloc.Comment,
			State:   state,
		}
	}

	algodImp.genesis = &genesis

	// Initialize lead node client if configured
	if algodImp.cfg.LeadNodeURL != "" {
		// Set default values for timing configurations
		// Default EnableLeadSync to true if not explicitly set
		if algodImp.cfg.EnableLeadSync == nil {
			enabled := true
			algodImp.cfg.EnableLeadSync = &enabled
		}

		// Check killswitch - if explicitly disabled, skip lead-based sync initialization
		if !*algodImp.cfg.EnableLeadSync {
			algodImp.logger.Warnf("Lead-based sync is DISABLED via killswitch (enable-lead-sync: false). Using master branch logic despite lead-node-url being configured.")
			// Don't initialize lead client - fall through to use database round for catchup
		} else {
			// Lead-based sync is enabled, proceed with initialization
			algodImp.logger.Info("Lead-based sync is ENABLED")

			if algodImp.cfg.LeadNodePollInterval == 0 {
				algodImp.cfg.LeadNodePollInterval = 500 * time.Millisecond
			}
			if algodImp.cfg.FollowerCatchupTimeout == 0 {
				algodImp.cfg.FollowerCatchupTimeout = 5 * time.Second
			}
			if algodImp.cfg.FollowerCatchupRetryInterval == 0 {
				algodImp.cfg.FollowerCatchupRetryInterval = 1 * time.Second
			}
			// LeadResyncDelay defaults to 0 (immediate), so no need to set default

			// Validate configuration
			if algodImp.cfg.LeadNodePollInterval <= 0 || algodImp.cfg.LeadNodePollInterval > 60*time.Second {
				return fmt.Errorf("lead-node-poll-interval must be > 0 and <= 60s, got: %v", algodImp.cfg.LeadNodePollInterval)
			}
			if algodImp.cfg.FollowerCatchupTimeout <= 0 {
				return fmt.Errorf("follower-catchup-timeout must be > 0, got: %v", algodImp.cfg.FollowerCatchupTimeout)
			}
			if algodImp.cfg.FollowerCatchupRetryInterval <= 0 {
				return fmt.Errorf("follower-catchup-retry-interval must be > 0, got: %v", algodImp.cfg.FollowerCatchupRetryInterval)
			}
			if algodImp.cfg.LeadResyncDelay < 0 {
				return fmt.Errorf("lead-resync-delay must be >= 0, got: %v", algodImp.cfg.LeadResyncDelay)
			}

			// Determine lead node token (use follower token if not specified)
			leadToken := algodImp.cfg.LeadNodeToken
			if leadToken == "" {
				leadToken = algodImp.cfg.Token
				algodImp.logger.Info("Lead node token not specified, using follower node token")
			}

			// Parse and validate lead node URL
			leadURL, err := url.Parse(algodImp.cfg.LeadNodeURL)
			if err != nil {
				return fmt.Errorf("invalid lead-node-url: %w", err)
			}
			if leadURL.Scheme != "http" && leadURL.Scheme != "https" {
				algodImp.cfg.LeadNodeURL = "http://" + algodImp.cfg.LeadNodeURL
				algodImp.logger.Infof("Added http prefix to lead node URL: %s", algodImp.cfg.LeadNodeURL)
			}

			// Create lead node client
			algodImp.leadClient, err = algod.MakeClient(algodImp.cfg.LeadNodeURL, leadToken)
			if err != nil {
				return fmt.Errorf("failed to create lead node client: %w", err)
			}

			// Get initial lead node status - blocks until available
			algodImp.logger.Info("Fetching lead node status for initialization...")
			leadStatus, err := algodImp.waitForLeadStatus()
			if err != nil {
				return fmt.Errorf("failed to get initial lead node status: %w", err)
			}

			leadRound := leadStatus.LastRound
			algodImp.logger.Infof("Lead node is at round %d, using as catchup target", leadRound)

			// Initialize lead state with initial round and timestamp
			initialState := leadNodeState{
				Round:     leadRound,
				Timestamp: time.Now().UTC(),
			}
			algodImp.leadState.Store(initialState)

			// Create polling context
			algodImp.pollingCtx, algodImp.pollingCancel = context.WithCancel(algodImp.ctx)

			// Start background goroutine for lead monitoring
			algodImp.startLeadNodePolling()

			algodImp.logger.Infof("Lead node polling enabled, initial round: %d at %s (UTC), interval: %v",
				initialState.Round,
				initialState.Timestamp.Format(time.RFC3339),
				algodImp.cfg.LeadNodePollInterval)

			// Use lead round as catchup target (same as master, but sourced from lead instead of database)
			return algodImp.catchupNode(genesis.Network, leadRound)
		}
	}

	// No lead-based sync - use database round
	return algodImp.catchupNode(genesis.Network, uint64(initProvider.NextDBRound()))
}

func (algodImp *algodImporter) GetGenesis() (*sdk.Genesis, error) {
	if algodImp.genesis != nil {
		return algodImp.genesis, nil
	}
	return nil, fmt.Errorf("algod importer is missing its genesis: GetGenesis() should be called only after Init()")
}

// waitForLeadStatus blocks until the lead node is available, retrying with exponential backoff
func (algodImp *algodImporter) waitForLeadStatus() (*models.NodeStatus, error) {
	backoff := 1 * time.Second
	maxBackoff := 30 * time.Second
	attempt := 0

	for {
		attempt++
		status, err := algodImp.leadClient.Status().Do(algodImp.ctx)
		if err == nil {
			if attempt > 1 {
				algodImp.logger.Infof("Successfully connected to lead node after %d attempts", attempt)
			}
			return &status, nil
		}

		algodImp.logger.Warnf("Failed to get lead node status (attempt %d), retrying in %v: %v",
			attempt, backoff, err)

		select {
		case <-time.After(backoff):
			// Exponential backoff with max cap
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		case <-algodImp.ctx.Done():
			return nil, fmt.Errorf("context cancelled while waiting for lead node (after %d attempts): %w",
				attempt, algodImp.ctx.Err())
		}
	}
}

// startLeadNodePolling starts a background goroutine that polls the lead node for status updates
func (algodImp *algodImporter) startLeadNodePolling() {
	algodImp.pollingWg.Add(1)
	go func() {
		defer algodImp.pollingWg.Done()

		ticker := time.NewTicker(algodImp.cfg.LeadNodePollInterval)
		defer ticker.Stop()

		previousRound := uint64(0)

		for {
			select {
			case <-ticker.C:
				status, err := algodImp.leadClient.Status().Do(algodImp.pollingCtx)
				if err != nil {
					algodImp.logger.Warnf("Failed to poll lead node status: %v", err)
					continue
				}

				newRound := status.LastRound

				// Log the status response details
				algodImp.logger.Tracef("Lead node status response: LastRound=%d, LastVersion=%s, NextVersion=%s, NextVersionRound=%d, TimeSinceLastRound=%d",
					status.LastRound,
					status.LastVersion,
					status.NextVersion,
					status.NextVersionRound,
					status.TimeSinceLastRound)

				if newRound != previousRound {
					// Create new state with current round and timestamp
					newState := leadNodeState{
						Round:     newRound,
						Timestamp: time.Now().UTC(),
					}

					// Store atomically
					algodImp.leadState.Store(newState)

					algodImp.logger.Infof("Lead node advanced to round %d at %s (previous: %d, delta: +%d)",
						newRound,
						newState.Timestamp.Format(time.RFC3339),
						previousRound,
						newRound-previousRound)

					previousRound = newRound
					// OnComplete will use this updated leadState to cap the sync
				}

			case <-algodImp.pollingCtx.Done():
				algodImp.logger.Info("Lead node polling stopped")
				return
			}
		}
	}()
}

func (algodImp *algodImporter) Close() error {
	// Cancel background goroutines if lead sync is enabled
	if algodImp.pollingCancel != nil {
		algodImp.pollingCancel()
		algodImp.pollingWg.Wait()
	}

	if algodImp.cancel != nil {
		algodImp.cancel()
	}
	return nil
}

func (algodImp *algodImporter) getDelta(rnd uint64) (sdk.LedgerStateDelta, error) {
	var delta sdk.LedgerStateDelta
	params := struct {
		Format string `url:"format,omitempty"`
	}{Format: "msgp"}
	// Note: this uses lenient decoding. GetRaw and msgpack.Decode would allow strict decoding.
	err := (*common.Client)(algodImp.aclient).GetRawMsgpack(algodImp.ctx, &delta, fmt.Sprintf("/v2/deltas/%d", rnd), params, nil)
	algodImp.logger.Tracef("importer algod.getDelta() called /v2/deltas/%d err: %v", rnd, err)
	if err != nil {
		return sdk.LedgerStateDelta{}, err
	}

	return delta, nil
}

// SyncError is used to indicate algod and conduit are not synchronized.
type SyncError struct {
	// retrievedRound is the round returned from an algod status call.
	retrievedRound uint64

	// expectedRound is the round conduit expected to have gotten back.
	expectedRound uint64

	// err is the error that was received from the endpoint caller.
	err error
}

// NewSyncError creates a new SyncError.
func NewSyncError(retrievedRound, expectedRound uint64, err error) *SyncError {
	return &SyncError{
		retrievedRound: retrievedRound,
		expectedRound:  expectedRound,
		err:            err,
	}
}

func (e *SyncError) Error() string {
	return fmt.Sprintf("wrong round returned from status for round: retrieved(%d) != expected(%d): %v", e.retrievedRound, e.expectedRound, e.err)
}

func (e *SyncError) Unwrap() error {
	return e.err
}

func waitForRoundWithTimeout(ctx context.Context, l *logrus.Logger, c *algod.Client, rnd uint64, to time.Duration) (uint64, error) {
	ctxWithTimeout, cf := context.WithTimeout(ctx, to)
	defer cf()
	status, err := c.StatusAfterBlock(rnd - 1).Do(ctxWithTimeout)
	l.Tracef("importer algod.waitForRoundWithTimeout() called StatusAfterBlock(%d) err: %v", rnd-1, err)

	if err == nil {
		// When c.StatusAfterBlock has a server-side timeout it returns the current status.
		// We use a context with timeout and the algod default timeout is 1 minute, so technically
		// with the current versions, this check should never be required.
		if rnd <= status.LastRound {
			return status.LastRound, nil
		}
		// algod's timeout should not be reached because context.WithTimeout is used
		return 0, NewSyncError(status.LastRound, rnd, fmt.Errorf("sync error, likely due to status after block timeout"))
	}

	// If there was a different error and the node is responsive, call status before returning a SyncError.
	status2, err2 := c.Status().Do(ctx)
	l.Tracef("importer algod.waitForRoundWithTimeout() called Status() err: %v", err2)
	if err2 != nil {
		// If there was an error getting status, return the original error.
		return 0, fmt.Errorf("unable to get status after block and status: %w", errors.Join(err, err2))
	}
	if status2.LastRound < rnd {
		return 0, NewSyncError(status2.LastRound, rnd, fmt.Errorf("status2.LastRound mismatch: %w", err))
	}

	// This is probably a connection error, not a SyncError.
	return 0, fmt.Errorf("unknown errors: StatusAfterBlock(%w), Status(%w)", err, err2)
}

func (algodImp *algodImporter) getBlockInner(rnd uint64) (data.BlockData, error) {
	var blockbytes []byte
	var blk data.BlockData

	nodeRound, err := waitForRoundWithTimeout(algodImp.ctx, algodImp.logger, algodImp.aclient, rnd, waitForRoundTimeout)
	if err != nil {
		err = fmt.Errorf("called waitForRoundWithTimeout: %w", err)
		algodImp.logger.Error(err.Error())
		return data.BlockData{}, err
	}
	start := time.Now()
	blockbytes, err = algodImp.aclient.BlockRaw(rnd).Do(algodImp.ctx)
	algodImp.logger.Tracef("importer algod.GetBlock() called BlockRaw(%d) err: %v", rnd, err)
	dt := time.Since(start)
	getAlgodRawBlockTimeSeconds.Observe(dt.Seconds())
	if err != nil {
		err = fmt.Errorf("error getting block for round %d: %w", rnd, err)
		algodImp.logger.Error(err.Error())
		return data.BlockData{}, err
	}
	tmpBlk := new(models.BlockResponse)
	err = msgpack.Decode(blockbytes, tmpBlk)
	if err != nil {
		return blk, fmt.Errorf("error decoding block for round %d: %w", rnd, err)
	}

	blk.BlockHeader = tmpBlk.Block.BlockHeader
	blk.Payset = tmpBlk.Block.Payset
	blk.Certificate = tmpBlk.Cert

	if algodImp.mode == followerMode {
		// Round 0 has no delta associated with it
		if rnd != 0 {
			var delta sdk.LedgerStateDelta
			delta, err = algodImp.getDelta(rnd)
			if err != nil {
				if nodeRound < rnd {
					err = fmt.Errorf("ledger state delta not found: node round (%d) is behind required round (%d), ensure follower node has its sync round set to the required round: %w", nodeRound, rnd, err)
				} else {
					err = fmt.Errorf("ledger state delta not found: node round (%d), required round (%d): verify follower node configuration and ensure follower node has its sync round set to the required round, re-deploying the follower node may be necessary: %w", nodeRound, rnd, err)
				}
				algodImp.logger.Error(err.Error())
				return data.BlockData{}, err
			}
			blk.Delta = &delta
		}
	}

	return blk, err
}

func (algodImp *algodImporter) GetBlock(rnd uint64) (data.BlockData, error) {
	// If lead-based sync is enabled, wait for lead to have this round before attempting to fetch
	if algodImp.isLeadBasedSyncEnabled() {
		algodImp.logger.Tracef("GetBlock(%d) checking if lead has this round", rnd)

		// Poll until lead has this round (with same timeout as waitForRoundWithTimeout)
		pollInterval := 100 * time.Millisecond
		deadline := time.Now().Add(waitForRoundTimeout)

		for {
			state := algodImp.leadState.Load().(leadNodeState)
			leadRound := state.Round

			if leadRound >= rnd {
				// Lead has this round! Ensure follower is syncing to it
				algodImp.logger.Tracef("GetBlock(%d) lead has round (lead=%d), setting follower sync", rnd, leadRound)

				// Proactively call SetSyncRound to ensure follower syncs to this round
				_, err := algodImp.aclient.SetSyncRound(rnd).Do(algodImp.ctx)
				if err != nil {
					algodImp.logger.Warnf("GetBlock(%d) failed to set sync round: %v", rnd, err)
				} else {
					algodImp.logger.Tracef("GetBlock(%d) SetSyncRound succeeded", rnd)
				}
				break
			}

			// Check if we've exceeded the timeout
			if time.Now().After(deadline) {
				algodImp.logger.Errorf("GetBlock(%d) timeout: requested block %d is greater than lead node's current block %d after waiting %v", rnd, rnd, leadRound, waitForRoundTimeout)
				return data.BlockData{}, fmt.Errorf("timeout waiting for lead to reach round %d (lead at %d after %v)", rnd, leadRound, waitForRoundTimeout)
			}

			// Lead doesn't have this round yet, wait and retry
			algodImp.logger.Tracef("GetBlock(%d) waiting for lead to advance (lead currently at %d)", rnd, leadRound)

			select {
			case <-time.After(pollInterval):
				// Continue polling
			case <-algodImp.ctx.Done():
				return data.BlockData{}, fmt.Errorf("context cancelled while waiting for lead to reach round %d", rnd)
			}
		}
	}

	// Now fetch the block (lead has it, follower should be syncing to it)
	blk, err := algodImp.getBlockInner(rnd)

	if err != nil {
		target := &SyncError{}
		if errors.As(err, &target) {
			algodImp.logger.Warnf("importer algod.GetBlock() sync error detected, attempting to recover: %s", err.Error())

			// Attempt recovery by calling SetSyncRound directly
			if algodImp.mode == followerMode {
				algodImp.logger.Infof("GetBlock sync error - calling SetSyncRound(%d) for recovery", rnd)
				_, _ = algodImp.aclient.SetSyncRound(rnd).Do(algodImp.ctx)
			}
		} else {
			err = fmt.Errorf("importer algod.GetBlock() error getting block for round %d, check node configuration: %s", rnd, err)
			algodImp.logger.Error(err.Error())
		}
		return data.BlockData{}, err
	}

	return blk, nil

}

func (algodImp *algodImporter) ProvideMetrics(subsystem string) []prometheus.Collector {
	getAlgodRawBlockTimeSeconds = initGetAlgodRawBlockTimeSeconds(subsystem)
	return []prometheus.Collector{
		getAlgodRawBlockTimeSeconds,
	}
}
