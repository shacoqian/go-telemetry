package store

import "sort"

// minSameSignObs 给出同号率所需的最少非零样本数。2 个同号有 1/2 概率是巧合，
// 3 个降到 1/4；与边车偏差账本的 MinObs 取同一值。
const minSameSignObs = 3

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

	// 同号率：正负各占多少，取多数那侧的占比。零值不参与——它既不是"偏正"
	// 也不是"偏负"，计进分母会把结论稀释成噪声。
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
	r.NonZero = pos + neg
	// 样本不够就不给数字：1 个非零样本必然"全部同号"，恒等于 1.00 —— 那反映的是
	// "只有一个非零样本"，不是"系统性单向偏"。线上 91.5% 的样本零偏差，几乎每个
	// token 都会踩这个坑，给出去的 1.00 会被当成"确定性成因"而误导排查方向。
	// 阈值与边车偏差账本的 MinObs 保持一致。
	if r.NonZero >= minSameSignObs {
		major := pos
		if neg > pos {
			major = neg
		}
		v := float64(major) / float64(r.NonZero)
		r.SameSign = &v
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
