package figures

// All draws every picture, in the guides' order.
func All() []*Fig {
	return []*Fig{
		l1Client(), l1Rules(),
		l2Recompute(), l2Cache(),
		l3Results(), l3Restart(), l3AppendTwice(),
		l4Lineage(), l4Lost(),
		l5Stages(), l5Exchange(),
		l6UDF(), l6Pruning(),
		l7Shuffle(), l7Swap(),
		l8Fixed(), l8Merge(),
		l9Joins(), l9Estimate(), l9DPP(),
		l10Skew(), l10WhoFixes(), l10Salt(),
		l11Skip(),
		l12Files(),
		l13Split(), l13Salt(),
		l14Session(),
		l15Manifest(), l15Memory(), l15TwoDeaths(),
		l16Abandoned(), l16Endless(), l16FIFO(), l16WherePython(),
		l17Elastic(), l17Pinned(), l17Decommission(),
		l18Replay(), l18Watermark(),
		l19Order(),
		l20Night(),
	}
}
