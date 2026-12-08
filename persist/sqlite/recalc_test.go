package sqlite

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	rhp4 "go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/hostd/v2/host/contracts"
	"go.sia.tech/hostd/v2/host/metrics"
	"go.sia.tech/hostd/v2/host/settings"
	"go.sia.tech/hostd/v2/host/storage"
	"go.sia.tech/hostd/v2/index"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

// TestRecalcVolumeMetricsEmptyVolume ensures that a volume with no
// volume_sectors rows is reset to zero. An interrupted force removal on an
// older version could delete every row of a volume while leaving the
// storage_volumes row behind with stale counts.
func TestRecalcVolumeMetricsEmptyVolume(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// one volume that keeps its sectors and one that loses all of its rows, so
	// the repair has to fix the second without disturbing the first
	kept, err := addTestVolume(db, "kept", 4)
	if err != nil {
		t.Fatal(err)
	}
	damaged, err := addTestVolume(db, "damaged", 4)
	if err != nil {
		t.Fatal(err)
	}

	// fill the volume being kept so it holds a nonzero count to preserve
	if err := db.SetReadOnly(damaged.ID, true); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if err := db.AddTempSector(frand.Entropy256(), 100, func(storage.SectorLocation) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.SetReadOnly(damaged.ID, false); err != nil {
		t.Fatal(err)
	}

	// reproduce the state a legacy interrupted force removal leaves: every
	// volume_sectors row gone, storage_volumes row still present with stale
	// counts.
	err = db.writeTransaction(func(tx *txn) error {
		if _, err := tx.Exec(`DELETE FROM volume_sectors WHERE volume_id=$1`, damaged.ID); err != nil {
			return err
		}
		_, err := tx.Exec(`UPDATE storage_volumes SET used_sectors=3, total_sectors=4 WHERE id=$1`, damaged.ID)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := db.RecalcMetrics(); err != nil {
		t.Fatal(err)
	}

	// the damaged volume must be zeroed
	if v, err := db.Volume(damaged.ID); err != nil {
		t.Fatal(err)
	} else if v.UsedSectors != 0 {
		t.Fatalf("expected 0 used sectors, got %v", v.UsedSectors)
	} else if v.TotalSectors != 0 {
		t.Fatalf("expected 0 total sectors, got %v", v.TotalSectors)
	}

	// the untouched volume must keep its counts
	if v, err := db.Volume(kept.ID); err != nil {
		t.Fatal(err)
	} else if v.UsedSectors != 4 {
		t.Fatalf("expected 4 used sectors, got %v", v.UsedSectors)
	} else if v.TotalSectors != 4 {
		t.Fatalf("expected 4 total sectors, got %v", v.TotalSectors)
	}

	// the global metrics must agree with the repaired volumes
	if usedSectors, totalSectors, err := db.StorageUsage(); err != nil {
		t.Fatal(err)
	} else if usedSectors != 4 {
		t.Fatalf("expected 4 used sectors, got %v", usedSectors)
	} else if totalSectors != 4 {
		t.Fatalf("expected 4 total sectors, got %v", totalSectors)
	}

	// the storage metrics must have been reset along with the volumes
	if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if m.Storage.PhysicalSectors != 4 {
		t.Fatalf("expected 4 physical sectors, got %v", m.Storage.PhysicalSectors)
	} else if m.Storage.TotalSectors != 4 {
		t.Fatalf("expected 4 total sectors, got %v", m.Storage.TotalSectors)
	}
}

// TestRecalcMetrics ensures that recalculating the metrics after wiping
// host_stats restores the supported database-backed metrics.
func TestRecalcMetrics(t *testing.T) {
	log := zaptest.NewLogger(t)
	db, err := OpenDatabase(filepath.Join(t.TempDir(), "test.db"), log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := addTestVolume(db, "test", 64); err != nil {
		t.Fatal(err)
	}

	prices := settings.Settings{
		ContractPrice:        types.Siacoins(1),
		BaseRPCPrice:         types.Siacoins(2),
		SectorAccessPrice:    types.Siacoins(3),
		StoragePrice:         types.Siacoins(4),
		EgressPrice:          types.Siacoins(5),
		IngressPrice:         types.Siacoins(6),
		CollateralMultiplier: 1.5,
	}
	if err := db.UpdateSettings(prices); err != nil {
		t.Fatal(err)
	}

	storeSectors := func(n int) []types.Hash256 {
		t.Helper()
		roots := make([]types.Hash256, n)
		for i := range roots {
			roots[i] = frand.Entropy256()
			if err := db.AddTempSector(roots[i], 1000, func(storage.SectorLocation) error { return nil }); err != nil {
				t.Fatal(err)
			}
		}
		return roots
	}

	renterKey := types.NewPrivateKeyFromSeed(frand.Bytes(32))
	hostKey := types.NewPrivateKeyFromSeed(frand.Bytes(32))
	addContract := func(negotiationHeight uint64) contracts.V2Contract {
		t.Helper()
		c := contracts.V2Contract{
			ID: frand.Entropy256(),
			V2FileContract: types.V2FileContract{
				RenterPublicKey:  renterKey.PublicKey(),
				HostPublicKey:    hostKey.PublicKey(),
				TotalCollateral:  types.Siacoins(100),
				ProofHeight:      100,
				ExpirationHeight: 200,
			},
			NegotiationHeight: negotiationHeight,
		}
		if err := db.AddV2Contract(c, rhp4.TransactionSet{}); err != nil {
			t.Fatal(err)
		}
		return c
	}
	usage := proto4.Usage{
		RPC:              types.Siacoins(1),
		Storage:          types.Siacoins(2),
		Ingress:          types.Siacoins(3),
		Egress:           types.Siacoins(4),
		RiskedCollateral: types.Siacoins(5),
	}

	active := addContract(50)
	successful := addContract(50)
	failed := addContract(50)
	renewed := addContract(50)
	rejected := addContract(0)
	addContract(50) // pending

	for _, c := range []*contracts.V2Contract{&active, &successful, &failed, &renewed} {
		roots := storeSectors(2)
		c.RevisionNumber++
		c.Filesize = proto4.SectorSize * uint64(len(roots))
		if err := db.ReviseV2Contract(c.ID, c.V2FileContract, nil, roots, usage); err != nil {
			t.Fatal(err)
		}
	}

	// unexpired temp sectors
	storeSectors(3)

	// fund and spend from accounts
	var account proto4.Account
	for range 3 {
		account = proto4.Account(types.GeneratePrivateKey().PublicKey())
		active.RevisionNumber++
		if _, err := db.RHP4CreditAccounts([]proto4.AccountDeposit{
			{Account: account, Amount: types.Siacoins(10)},
		}, active.ID, active.V2FileContract, proto4.Usage{AccountFunding: types.Siacoins(10)}); err != nil {
			t.Fatal(err)
		} else if err := db.RHP4DebitAccount(account, proto4.Usage{Storage: types.Siacoins(2), Egress: types.Siacoins(1)}); err != nil {
			t.Fatal(err)
		}
	}

	// A pool attachment creates an account only if it doesn't already exist.
	pool := proto4.Account(types.GeneratePrivateKey().PublicKey())
	poolAccount := proto4.Account(types.GeneratePrivateKey().PublicKey())
	active.RevisionNumber++
	if _, err := db.RHP4CreditPools([]proto4.AccountDeposit{
		{Account: pool, Amount: types.Siacoins(10)},
	}, active.ID, active.V2FileContract, proto4.Usage{AccountFunding: types.Siacoins(10)}); err != nil {
		t.Fatal(err)
	}
	attachments := []proto4.PoolAttachment{
		{Account: poolAccount, Pool: pool, ValidUntil: time.Now().Add(time.Minute)},
		{Account: poolAccount, Pool: pool, ValidUntil: time.Now().Add(time.Minute)},
		{Account: account, Pool: pool, ValidUntil: time.Now().Add(time.Minute)},
	}
	for range 2 {
		if err := db.RHP4AttachPools(attachments); err != nil {
			t.Fatal(err)
		}
	}

	var confirmed []types.V2FileContractElement
	for _, c := range []contracts.V2Contract{active, successful, failed, renewed} {
		confirmed = append(confirmed, types.V2FileContractElement{ID: c.ID, V2FileContract: c.V2FileContract})
	}
	// wallet outputs: one spent later, one maturing later and one still immature
	newElement := func(value uint32, maturityHeight uint64) types.SiacoinElement {
		return types.SiacoinElement{
			ID:             frand.Entropy256(),
			StateElement:   types.StateElement{LeafIndex: frand.Uint64n(1 << 32)},
			SiacoinOutput:  types.SiacoinOutput{Value: types.Siacoins(value), Address: types.VoidAddress},
			MaturityHeight: maturityHeight,
		}
	}
	spent, maturing, immature := newElement(10, 0), newElement(20, 100), newElement(30, 300)
	blockTime := time.Now().Truncate(statInterval).Add(-3 * statInterval)

	err = db.UpdateChainState(func(itx index.UpdateTx) error {
		if err := itx.ApplyContracts(types.ChainIndex{Height: 60}, contracts.StateChanges{ConfirmedV2: confirmed}); err != nil {
			return err
		} else if err := itx.WalletApplyIndex(types.ChainIndex{Height: 60}, []types.SiacoinElement{spent, maturing, immature}, nil, nil, blockTime); err != nil {
			return err
		}
		_, _, err := itx.RejectContracts(types.ChainIndex{Height: 60}, 10)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	err = db.UpdateChainState(func(itx index.UpdateTx) error {
		if err := itx.ApplyContracts(types.ChainIndex{Height: 100}, contracts.StateChanges{
			SuccessfulV2: []types.FileContractID{successful.ID},
			FailedV2:     []types.FileContractID{failed.ID},
			RenewedV2:    []types.FileContractID{renewed.ID},
		}); err != nil {
			return err
		} else if err := itx.WalletApplyIndex(types.ChainIndex{Height: 100}, nil, []types.SiacoinElement{spent}, nil, blockTime.Add(statInterval)); err != nil {
			return err
		}
		return itx.SetLastIndex(types.ChainIndex{Height: 100})
	})
	if err != nil {
		t.Fatal(err)
	}

	// sanity check that every status is represented
	if c, err := db.V2Contract(rejected.ID); err != nil {
		t.Fatal(err)
	} else if c.Status != contracts.V2ContractStatusRejected {
		t.Fatalf("expected rejected contract, got %v", c.Status)
	}

	expected, err := db.Metrics(time.Now())
	if err != nil {
		t.Fatal(err)
	} else if !expected.Wallet.Balance.Equals(types.Siacoins(20)) || !expected.Wallet.ImmatureBalance.Equals(types.Siacoins(30)) {
		t.Fatalf("unexpected wallet metrics %+v", expected.Wallet)
	} else if expected.Accounts.Active != 4 || expected.Accounts.Balance != types.Siacoins(21) {
		t.Fatalf("expected 4 accounts with 21 SC, got %+v", expected.Accounts)
	} else if expected.Pricing != (metrics.Pricing{
		ContractPrice: prices.ContractPrice, BaseRPCPrice: prices.BaseRPCPrice, SectorAccessPrice: prices.SectorAccessPrice,
		StoragePrice: prices.StoragePrice, EgressPrice: prices.EgressPrice, IngressPrice: prices.IngressPrice,
		CollateralMultiplier: prices.CollateralMultiplier,
	}) {
		t.Fatalf("unexpected pricing metrics %+v", expected.Pricing)
	}

	err = db.writeTransaction(func(tx *txn) error {
		_, err := tx.Exec(`DELETE FROM host_stats`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := db.RecalcMetrics(); err != nil {
		t.Fatal(err)
	}

	// read at the current time in case the recalculation crossed a stat interval
	got, err := db.Metrics(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	expected.Timestamp = got.Timestamp

	// Historical counters and legacy registry metrics aren't rebuilt.
	expected.Data = metrics.DataMetrics{}
	expected.Registry = metrics.Registry{}
	expected.Storage.LostSectors = 0
	expected.Storage.Reads, expected.Storage.Writes = 0, 0
	expected.Storage.ReadBytes, expected.Storage.WriteBytes = 0, 0
	expected.Storage.SectorCacheHits, expected.Storage.SectorCacheMisses = 0, 0

	if !reflect.DeepEqual(expected, got) {
		t.Fatalf("metrics mismatch after recalculation:\nexpected %+v\ngot      %+v", expected, got)
	}

	// Simulate catching up after downtime: this block predates the repair
	// snapshot, but spends the 20 SC output and matures the remaining 30 SC.
	catchupIndex := types.ChainIndex{Height: 300}
	catchupTime := blockTime.Add(2 * statInterval)
	if err := db.UpdateChainState(func(tx index.UpdateTx) error {
		if err := tx.WalletApplyIndex(catchupIndex, nil, []types.SiacoinElement{maturing}, nil, catchupTime); err != nil {
			return err
		}
		return tx.SetLastIndex(catchupIndex)
	}); err != nil {
		t.Fatal(err)
	}
	if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if m.Wallet.Balance != types.Siacoins(30) || !m.Wallet.ImmatureBalance.IsZero() {
		t.Fatalf("unexpected wallet metrics after catch-up: %+v", m.Wallet)
	}

	if err := db.UpdateChainState(func(tx index.UpdateTx) error {
		if err := tx.WalletRevertIndex(catchupIndex, nil, []types.SiacoinElement{maturing}, catchupTime); err != nil {
			return err
		}
		return tx.SetLastIndex(types.ChainIndex{Height: 299})
	}); err != nil {
		t.Fatal(err)
	}
	if m, err := db.Metrics(time.Now()); err != nil {
		t.Fatal(err)
	} else if m.Wallet != expected.Wallet {
		t.Fatalf("expected wallet metrics %+v after revert, got %+v", expected.Wallet, m.Wallet)
	}
}
