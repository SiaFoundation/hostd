package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"

	"go.sia.tech/core/consensus"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils"
	"go.sia.tech/coreutils/chain"
	"go.sia.tech/coreutils/wallet"
	"go.sia.tech/hostd/v2/build"
	"go.sia.tech/hostd/v2/config"
	"go.sia.tech/hostd/v2/internal/filelock"
	"go.sia.tech/hostd/v2/persist/sqlite"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
	"lukechampine.com/flagg"
)

const (
	walletSeedEnvVar  = "HOSTD_WALLET_SEED"
	apiPasswordEnvVar = "HOSTD_API_PASSWORD"
	configFileEnvVar  = "HOSTD_CONFIG_FILE"
	dataDirEnvVar     = "HOSTD_DATA_DIR"
	logFileEnvVar     = "HOSTD_LOG_FILE_PATH"
)

var (
	cfg = config.Config{
		Directory:      os.Getenv(dataDirEnvVar),    // default to env variable
		RecoveryPhrase: os.Getenv(walletSeedEnvVar), // default to env variable
		AutoOpenWebUI:  true,

		HTTP: config.HTTP{
			Address:  "127.0.0.1:9980",
			Password: os.Getenv(apiPasswordEnvVar),
		},
		Explorer: config.ExplorerData{},
		Syncer: config.Syncer{
			Address:   ":9981",
			Bootstrap: true,
		},
		Consensus: config.Consensus{
			Network:        "mainnet",
			IndexBatchSize: 1000,
		},
		RHP4: config.RHP4{
			ListenAddresses: []config.RHP4ListenAddress{
				{
					Protocol: "tcp",
					Address:  ":9984",
				},
				{
					Protocol: "quic",
					Address:  ":9984",
				},
			},
		},
		Storage: config.Storage{
			EnableMerkleCache: true,
		},
		Log: config.Log{
			File: config.LogFile{
				Enabled: true,
				Level:   zap.NewAtomicLevelAt(zap.InfoLevel),
				Format:  "json",
				Path:    os.Getenv(logFileEnvVar),

				MaxSize:    100,
				MaxBackups: 10,
				Compress:   true,
			},
			StdOut: config.StdOut{
				Enabled:    true,
				Level:      zap.NewAtomicLevelAt(zap.InfoLevel),
				Format:     "human",
				EnableANSI: runtime.GOOS != "windows",
			},
		},
	}

	disableStdin bool
)

func openBrowser(url string) error {
	switch runtime.GOOS {
	case "linux":
		return exec.Command("xdg-open", url).Start()
	case "windows":
		return exec.Command("rundll32", "url.dll,FileProtocolHandler", url).Start()
	case "darwin":
		return exec.Command("open", url).Start()
	default:
		return fmt.Errorf("unsupported platform %q", runtime.GOOS)
	}
}

func tryConfigPaths() []string {
	if str := os.Getenv(configFileEnvVar); str != "" {
		return []string{str}
	}

	paths := []string{
		"hostd.yml",
	}
	if str := os.Getenv(dataDirEnvVar); str != "" {
		paths = append(paths, filepath.Join(str, "hostd.yml"))
	}

	switch runtime.GOOS {
	case "windows":
		paths = append(paths, filepath.Join(os.Getenv("APPDATA"), "hostd", "hostd.yml"))
	case "darwin":
		paths = append(paths, filepath.Join(os.Getenv("HOME"), "Library", "Application Support", "hostd", "hostd.yml"))
	case "linux", "freebsd", "openbsd":
		paths = append(paths,
			filepath.Join(string(filepath.Separator), "etc", "hostd", "hostd.yml"),
			filepath.Join(string(filepath.Separator), "var", "lib", "hostd", "hostd.yml"), // old default for the Linux service
		)
	}
	return paths
}

// tryLoadConfig tries to load the config file. It will try multiple locations
// based on GOOS starting with PWD/hostd.yml. If the file does not exist, it will
// try the next location. If an error occurs while loading the file, it will
// print the error and exit. If the config is successfully loaded, the path to
// the config file is returned.
func tryLoadConfig() string {
	for _, fp := range tryConfigPaths() {
		if err := config.LoadFile(fp, &cfg); err == nil {
			return fp
		} else if !errors.Is(err, os.ErrNotExist) {
			checkFatalError("failed to load config file", err)
		}
	}
	return ""
}

// jsonEncoder returns a zapcore.Encoder that encodes logs as JSON intended for
// parsing.
func jsonEncoder() zapcore.Encoder {
	cfg := zap.NewProductionEncoderConfig()
	cfg.EncodeTime = zapcore.RFC3339TimeEncoder
	return zapcore.NewJSONEncoder(cfg)
}

// humanEncoder returns a zapcore.Encoder that encodes logs as human-readable
// text.
func humanEncoder(showColors bool) zapcore.Encoder {
	cfg := zap.NewProductionEncoderConfig()
	cfg.EncodeTime = zapcore.RFC3339TimeEncoder
	cfg.EncodeDuration = zapcore.StringDurationEncoder

	if showColors {
		cfg.EncodeLevel = zapcore.CapitalColorLevelEncoder
	} else {
		cfg.EncodeLevel = zapcore.CapitalLevelEncoder
	}

	cfg.StacktraceKey = ""
	cfg.CallerKey = ""
	return zapcore.NewConsoleEncoder(cfg)
}

func initStdoutLog(colored bool, level zap.AtomicLevel) *zap.Logger {
	core := zapcore.NewCore(humanEncoder(colored), zapcore.Lock(os.Stdout), level)
	return zap.New(core, zap.AddCaller())
}

// checkDirWritable returns an error if files cannot be created in dir.
func checkDirWritable(dir string) error {
	f, err := os.CreateTemp(dir, ".hostd-write-check-*")
	if err != nil {
		return err
	}
	f.Close()
	return os.Remove(f.Name())
}

const (
	rootUsage = `Usage:
hostd [flags] [command]

Run 'hostd' with no commands to start the storage provider daemon.

Commands:
	version		Print the hostd version
	seed		Generate a new wallet seed and print the corresponding address
	config		Print the default hostd config
	recalculate	Recalculate the derived metrics in the SQLite3 database
	sqlite3		Perform various operations on the SQLite3 database
	consensus	Perform various operations on the consensus database
`

	versionUsage = `Usage:
hostd version

Print the version of hostd.`

	seedUsage = `Usage:
hostd seed

Generate a secure BIP-39 seed phrase and corresponding address. The seed phrase should be added to the config file or set as the HOSTD_WALLET_SEED environment variable.
`

	configUsage = `Usage:
hostd config

Interactively configure hostd. The resulting config will be saved to hostd.yml or the file specified by the HOSTD_CONFIG_FILE environment variable.
`

	recalculateUsage = `Usage:
hostd recalculate <srcPath>

Recalculates the metrics that are derived from other tables in the SQLite3
database, repairing them if they have drifted: contract account funding,
contract revenue and collateral, and each volume's used and total sector
counts. The database is vacuumed afterwards, which temporarily requires free
disk space roughly equal to the size of the database.

This command is not safe to run while the host is running.
`

	sqlite3Usage = `Usage:
hostd sqlite3 [subcommand]

Perform various operations on the SQLite3 database.

Commands:
	backup	Create a backup of the SQLite3 database
	integrity	Check the integrity of the SQLite3 database
`

	sqlite3IntegrityUsage = `Usage:
hostd sqlite3 integrity <srcPath>

Check the integrity of the SQLite3 database at the specified path. This is not safe to run while the host is running.
`

	sqlite3BackupUsage = `Usage:
hostd sqlite3 backup <srcPath> <destPath>

Create a backup of the SQLite3 database at the specified path. This is safe to run while the host is running.
`

	consensusUsage = `Usage:
hostd consensus [subcommand]

Perform various operations on the consensus database.

Commands:
	prune	Shrink the consensus database by removing history the host no longer needs
`

	consensusPruneUsage = `Usage:
hostd consensus prune

Rewrites the consensus database in the data directory, retaining only the
blocks and state needed to operate the host from its last scanned chain index.
The number of blocks kept below the last scanned index is set by the
consensus.pruneTarget config value. The pruned database is written alongside the
original and atomically replaces it on success, which temporarily requires
free disk space roughly equal to the size of the pruned database.

This command is not safe to run while the host is running.
`
)

// checkFatalError prints an error message to stderr and exits with a 1 exit code. If err is nil, this is a no-op.
func checkFatalError(context string, err error) {
	if err == nil {
		return
	}
	os.Stderr.WriteString(fmt.Sprintf("%s: %s\n", context, err))
	os.Exit(1)
}

// lockDataDir exclusively locks the data directory. If the filesystem does not
// support locking, a warning is printed and the directory is left unlocked. The
// returned function releases the lock.
func lockDataDir(dir string) (func(), error) {
	f, err := filelock.LockDir(dir)
	if errors.Is(err, errors.ErrUnsupported) {
		fmt.Fprintf(os.Stderr, "WARNING: unable to lock data directory, multiple instances must not use it at the same time: %s\n", err)
		return func() {}, nil
	} else if err != nil {
		return nil, fmt.Errorf("failed to lock data directory: %w", err)
	}
	return func() { f.Close() }, nil
}

func runBackupCommand(srcPath, destPath string) error {
	if err := sqlite.Backup(context.Background(), srcPath, destPath); err != nil {
		return fmt.Errorf("failed to backup database: %w", err)
	}
	return nil
}

func runIntegrityCommand(ctx context.Context, srcPath string, log *zap.Logger) error {
	return sqlite.IntegrityCheck(ctx, srcPath, log)
}

func runRecalcCommand(srcPath string, log *zap.Logger) error {
	unlock, err := lockDataDir(filepath.Dir(srcPath))
	if err != nil {
		return err
	}
	defer unlock()

	db, err := sqlite.OpenDatabase(srcPath, log)
	if err != nil {
		log.Fatal("failed to open database", zap.Error(err))
	}
	defer db.Close()

	if err := db.CheckContractAccountFunding(); err != nil {
		log.Fatal("failed to check contract account funding", zap.Error(err))
	} else if err := db.RecalcContractAccountFunding(); err != nil {
		log.Fatal("failed to recalculate contract account funding", zap.Error(err))
	} else if err := db.CheckContractAccountFunding(); err != nil {
		log.Fatal("failed to check contract account funding", zap.Error(err))
	} else if err := db.RecalcMetrics(); err != nil {
		log.Fatal("failed to recalculate metrics", zap.Error(err))
	} else if err := db.RecalcSectorReferences(); err != nil {
		log.Fatal("failed to recalculate sector references", zap.Error(err))
	} else if err := db.Vacuum(); err != nil {
		log.Fatal("failed to vacuum database", zap.Error(err))
	}
	return nil
}

// checkConsensusTip verifies that the consensus database's best chain at the
// height of the last scanned index matches the index itself. The host resets
// chain-derived state and rescans if they differ on startup, which requires
// history that pruning would remove.
func checkConsensusTip(path string, network *consensus.Network, genesisBlock types.Block, tip types.ChainIndex, log *zap.Logger) error {
	bdb, err := coreutils.OpenBoltChainDB(path)
	if err != nil {
		return fmt.Errorf("failed to open consensus database: %w", err)
	}
	defer bdb.Close()

	dbstore, err := chain.NewDBStore(bdb, network, genesisBlock, chain.NewZapMigrationLogger(log.Named("chain")))
	if err != nil {
		return fmt.Errorf("failed to create chain store: %w", err)
	}
	snapshot, release := dbstore.Snapshot()
	defer release()

	index, ok := snapshot.BestIndex(tip.Height)
	if !ok {
		return fmt.Errorf("consensus database tip %v is below last scanned index %v: start hostd to reconcile state before pruning", snapshot.TipState().Index, tip)
	} else if index != tip {
		return fmt.Errorf("consensus database has %v at height %d but last scanned index is %v: start hostd to reconcile state before pruning", index, tip.Height, tip)
	}
	return nil
}

func pruneConsensusDB(dir string, network *consensus.Network, genesisBlock types.Block, pruneTarget uint64, log *zap.Logger) error {
	if pruneTarget == 0 {
		return errors.New("consensus.pruneTarget must be set")
	}

	unlock, err := lockDataDir(dir)
	if err != nil {
		return err
	}
	defer unlock()

	store, err := openSQLite3Database(dir, log.Named("sqlite3"))
	if err != nil {
		return fmt.Errorf("failed to open database: %w", err)
	}
	tip, err := store.Tip()
	store.Close()
	if err != nil {
		return fmt.Errorf("failed to get last scanned index: %w", err)
	} else if tip == (types.ChainIndex{}) {
		return errors.New("host has not scanned any blocks")
	}

	if tip.Height <= pruneTarget {
		return fmt.Errorf("last scanned height %d is too low to prune", tip.Height)
	}
	height := tip.Height - pruneTarget

	path := filepath.Join(dir, "consensus.db")
	before, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("failed to stat consensus database: %w", err)
	} else if err := checkConsensusTip(path, network, genesisBlock, tip, log); err != nil {
		return err
	}
	log.Info("pruning consensus database", zap.String("path", path), zap.Uint64("height", height), zap.Stringer("lastScannedIndex", tip))
	if err := coreutils.PruneBoltChainDB(path, network, height, chain.NewZapMigrationLogger(log.Named("chain"))); err != nil {
		return fmt.Errorf("failed to prune consensus database: %w", err)
	}
	after, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("failed to stat pruned consensus database: %w", err)
	}
	log.Info("pruned consensus database", zap.Int64("sizeBefore", before.Size()), zap.Int64("sizeAfter", after.Size()))
	return nil
}

func runConsensusPruneCommand(cfg config.Config, log *zap.Logger) error {
	var network *consensus.Network
	var genesisBlock types.Block
	switch cfg.Consensus.Network {
	case "mainnet":
		network, genesisBlock = chain.Mainnet()
	case "zen":
		network, genesisBlock = chain.TestnetZen()
	default:
		return errors.New("invalid network: must be one of 'mainnet' or 'zen'")
	}
	return pruneConsensusDB(cfg.Directory, network, genesisBlock, cfg.Consensus.PruneTarget, log)
}

func main() {
	var instantSync bool
	// attempt to load the config file, command line flags will override any
	// values set in the config file
	configPath := tryLoadConfig()

	// set the data directory to the default if it is not set
	cfg.Directory = defaultDataDirectory(cfg.Directory)

	rootCmd := flagg.Root
	rootCmd.Usage = flagg.SimpleUsage(rootCmd, rootUsage)
	rootCmd.StringVar(&cfg.Name, "name", cfg.Name, "a friendly name for the host, only used for display")
	rootCmd.StringVar(&cfg.Directory, "dir", cfg.Directory, "directory to store hostd metadata")
	rootCmd.BoolVar(&disableStdin, "env", false, "disable stdin prompts for environment variables (default false)")
	rootCmd.BoolVar(&cfg.AutoOpenWebUI, "openui", cfg.AutoOpenWebUI, "automatically open the web UI on startup")
	rootCmd.BoolVar(&instantSync, "instant", false, "enable instant sync mode for faster initial sync")
	// syncer
	rootCmd.StringVar(&cfg.Syncer.Address, "syncer.address", cfg.Syncer.Address, "address to listen on for peer connections")
	rootCmd.BoolVar(&cfg.Syncer.Bootstrap, "syncer.bootstrap", cfg.Syncer.Bootstrap, "bootstrap the gateway and consensus modules")
	// consensus
	rootCmd.StringVar(&cfg.Consensus.Network, "network", cfg.Consensus.Network, "network name (mainnet, zen, etc)")

	var rhp4Override string
	rootCmd.StringVar(&rhp4Override, "rhp4", "", "address to listen on for RHP4 connections")
	// http
	rootCmd.StringVar(&cfg.HTTP.Address, "http", cfg.HTTP.Address, "address to serve API on")
	// log
	var levelOverride string
	rootCmd.StringVar(&levelOverride, "log.level", "", "log level (debug, info, warn, error)")

	versionCmd := flagg.New("version", versionUsage)
	seedCmd := flagg.New("seed", seedUsage)
	configCmd := flagg.New("config", configUsage)
	recalculateCmd := flagg.New("recalculate", recalculateUsage)
	sqlite3Cmd := flagg.New("sqlite3", sqlite3Usage)
	sqlite3BackupCmd := flagg.New("backup", sqlite3BackupUsage)
	sqlite3IntegrityCmd := flagg.New("integrity", sqlite3IntegrityUsage)
	consensusCmd := flagg.New("consensus", consensusUsage)
	consensusPruneCmd := flagg.New("prune", consensusPruneUsage)

	cmd := flagg.Parse(flagg.Tree{
		Cmd: rootCmd,
		Sub: []flagg.Tree{
			{Cmd: versionCmd},
			{Cmd: seedCmd},
			{Cmd: configCmd},
			{Cmd: recalculateCmd},
			{
				Cmd: sqlite3Cmd,
				Sub: []flagg.Tree{
					{Cmd: sqlite3IntegrityCmd},
					{Cmd: sqlite3BackupCmd},
				},
			},
			{
				Cmd: consensusCmd,
				Sub: []flagg.Tree{
					{Cmd: consensusPruneCmd},
				},
			},
		},
	})

	// override the RHP4 address for all listeners if the flag is set
	if rhp4Override != "" {
		for i := range cfg.RHP4.ListenAddresses {
			cfg.RHP4.ListenAddresses[i].Address = rhp4Override
		}
	}

	// override the log level if the flag is set
	if levelOverride != "" {
		var level zap.AtomicLevel
		checkFatalError("failed to parse level arg", level.UnmarshalText([]byte(levelOverride)))
		cfg.Log.File.Level = level
		cfg.Log.StdOut.Level = level
	}

	switch cmd {
	case versionCmd:
		if len(cmd.Args()) != 0 {
			cmd.Usage()
			return
		}

		fmt.Println("hostd", build.Version())
		fmt.Println("Commit:", build.Commit())
		fmt.Println("Build Date:", build.Time())
	case seedCmd:
		if len(cmd.Args()) != 0 {
			cmd.Usage()
			return
		}

		var seed [32]byte
		phrase := wallet.NewSeedPhrase()
		checkFatalError("failed to generate seed", wallet.SeedFromPhrase(&seed, phrase))
		key := wallet.KeyFromSeed(&seed, 0)
		fmt.Println("Recovery Phrase:", phrase)
		fmt.Println("Address", types.StandardUnlockHash(key.PublicKey()))
	case configCmd:
		if len(cmd.Args()) != 0 {
			cmd.Usage()
			return
		}

		runConfigCmd(configPath)
	case recalculateCmd:
		if len(cmd.Args()) != 1 {
			cmd.Usage()
			return
		}

		log := initStdoutLog(cfg.Log.StdOut.EnableANSI, cfg.Log.StdOut.Level)
		defer log.Sync()

		checkFatalError("command failed", runRecalcCommand(cmd.Arg(0), log))
	case sqlite3Cmd:
		cmd.Usage()
	case sqlite3IntegrityCmd:
		if len(cmd.Args()) != 1 {
			cmd.Usage()
			return
		}

		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()

		log := initStdoutLog(cfg.Log.StdOut.EnableANSI, cfg.Log.StdOut.Level)
		defer log.Sync()

		log.Info("running integrity check")
		checkFatalError("integrity check failed", runIntegrityCommand(ctx, cmd.Arg(0), log))
		log.Info("integrity check passed")

		log.Info("running foreign key check")
		checkFatalError("foreign key check failed", sqlite.ForeignKeyCheck(ctx, cmd.Arg(0), log))
		log.Info("foreign key check passed")
	case sqlite3BackupCmd:
		if len(cmd.Args()) != 2 {
			cmd.Usage()
			return
		}

		checkFatalError("command failed", runBackupCommand(cmd.Arg(0), cmd.Arg(1)))
	case consensusCmd:
		cmd.Usage()
	case consensusPruneCmd:
		if len(cmd.Args()) != 0 {
			cmd.Usage()
			return
		}

		log := initStdoutLog(cfg.Log.StdOut.EnableANSI, cfg.Log.StdOut.Level)
		defer log.Sync()

		checkFatalError("command failed", runConsensusPruneCommand(cfg, log))
	case rootCmd:
		if len(cmd.Args()) != 0 {
			cmd.Usage()
			return
		}

		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()

		// check that the API password is set
		if cfg.HTTP.Password == "" {
			if disableStdin {
				checkFatalError("API password not set", errors.New("API password must be set via environment variable or config file when --env flag is set"))
			}
			setAPIPassword()
		}

		// check that the wallet seed is set
		if cfg.RecoveryPhrase == "" {
			if disableStdin {
				checkFatalError("wallet seed not set", errors.New("wallet seed must be set via environment variable or config file when --env flag is set"))
			}
			setSeedPhrase()
		}

		if cfg.Directory != "" {
			// create the data directory if it does not already exist
			if err := os.MkdirAll(cfg.Directory, 0700); err != nil {
				checkFatalError("failed to create data directory", err)
			}
		}

		// prevent multiple instances from using the same data directory
		unlock, err := lockDataDir(cfg.Directory)
		checkFatalError("failed to start", err)
		defer unlock()

		// configure the logger
		if !cfg.Log.StdOut.Enabled && !cfg.Log.File.Enabled {
			checkFatalError("logging disabled", errors.New("either stdout or file logging must be enabled"))
		}

		var logCores []zapcore.Core
		if cfg.Log.StdOut.Enabled {
			var encoder zapcore.Encoder
			switch cfg.Log.StdOut.Format {
			case "json":
				encoder = jsonEncoder()
			default: // stdout defaults to human
				encoder = humanEncoder(cfg.Log.StdOut.EnableANSI)
			}

			// create the stdout logger
			logCores = append(logCores, zapcore.NewCore(encoder, zapcore.Lock(os.Stdout), cfg.Log.StdOut.Level))
		}

		if cfg.Log.File.Enabled {
			// normalize log path
			if cfg.Log.File.Path == "" {
				cfg.Log.File.Path = filepath.Join(cfg.Directory, "hostd.log")
			}

			// configure file logging
			var encoder zapcore.Encoder
			switch cfg.Log.File.Format {
			case "human":
				encoder = humanEncoder(false) // disable colors in file log
			default: // log file defaults to JSON
				encoder = jsonEncoder()
			}

			fileWriter, closeFn, err := zap.Open(cfg.Log.File.Path)
			checkFatalError("failed to open log file", err)
			if cfg.Log.File.MaxSize > 0 {
				// rotation renames and creates files next to the log
				checkFatalError("log directory must be writable for log rotation (set log.file.maxSize to 0 to disable)", checkDirWritable(filepath.Dir(cfg.Log.File.Path)))
				// opening with zap first fails fast on a bad path and avoids
				// lumberjack's 0600 default mode
				closeFn()
				lj := &lumberjack.Logger{
					Filename:   cfg.Log.File.Path,
					MaxSize:    cfg.Log.File.MaxSize,
					MaxBackups: cfg.Log.File.MaxBackups,
					MaxAge:     cfg.Log.File.MaxAge,
					Compress:   cfg.Log.File.Compress,
				}
				fileWriter, closeFn = zapcore.AddSync(lj), func() { lj.Close() }
			}
			defer closeFn()

			// create the file logger
			logCores = append(logCores, zapcore.NewCore(encoder, zapcore.Lock(fileWriter), cfg.Log.File.Level))
		}

		var log *zap.Logger
		if len(logCores) == 1 {
			log = zap.New(logCores[0], zap.AddCaller())
		} else {
			log = zap.New(zapcore.NewTee(logCores...), zap.AddCaller())
		}
		defer log.Sync()

		// redirect stdlib log to zap
		zap.RedirectStdLog(log.Named("stdlib"))

		log.Info("hostd", zap.String("version", build.Version()), zap.String("network", cfg.Consensus.Network), zap.String("commit", build.Commit()), zap.Time("buildDate", build.Time()))

		var seed [32]byte
		checkFatalError("failed to load wallet seed", wallet.SeedFromPhrase(&seed, cfg.RecoveryPhrase))
		walletKey := wallet.KeyFromSeed(&seed, 0)

		checkFatalError("daemon startup failed", runRootCmd(ctx, cfg, walletKey, instantSync, log))
	}
}
