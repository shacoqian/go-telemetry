package store

import "sort"

// summarize 计算一组样本的统计量。
//
// 分位用最近秩法(nearest-rank)而非插值：埋点样本常常只有个位数，
// 插值会造出一个实际不存在的"中间值"，排查时对不上任何一条原始记录。
func summarize(group string, vals []float64, first, last int64) AggRow {
	r := AggRow{Group: group, Count: int64(len(vals)), FirstSec: first, LastSec: last}
	if len(vals) == 0 {
		return r
	}
	sort.Float64s(vals)
	r.Min, r.Max = vals[0], vals[len(vals)-1]
	r.Median = pct(vals, 0.5)
	r.P10 = pct(vals, 0.1)
	r.P90 = pct(vals, 0.9)

	// 同号率：正负各占多少，取多数那侧的占比。
	// 恒定单向(接近 1)指向确定性成因——税没测出、选路不同、计价公式错；
	// 双向抖动(接近 0.5)指向状态滞后，那类拦不住也不该拦。
	var pos, neg int
	for _, v := range vals {
		switch {
		case v > 0:
			pos++
		case v < 0:
			neg++
		}
	}
	if n := pos + neg; n > 0 {
		major := pos
		if neg > pos {
			major = neg
		}
		r.SameSign = float64(major) / float64(n)
	}
	return r
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p * float64(len(sorted)))
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}
