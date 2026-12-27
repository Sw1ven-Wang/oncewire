package types

import (
	"reflect"
	"sort"
	"testing"
)

func TestNormalizeRanges(t *testing.T) {
	for _, c := range []struct{ in, want []Range }{
		{[]Range{{5, 7}, {8, 10}}, []Range{{5, 7}, {8, 10}}},
		{[]Range{{5, 7}, {8, 0}}, []Range{{5, 7}, {8, 0}}},
		{[]Range{{1, 100}, {1, 50}, {200, 0}}, []Range{{1, 100}, {200, 0}}},
		{[]Range{{1, 4}, {2, 4}, {4, 7}}, []Range{{1, 7}}},
		{[]Range{{3, 0}, {4, 0}, {9, 0}}, []Range{{3, 5}, {9, 0}}},
		{[]Range{{3, 0}, {3, 0}, {4, 0}, {1, 0}}, []Range{{1, 0}, {3, 5}}},
	} {
		sort.Sort(RangeSorter(c.in))
		if got := []Range(RangeSorter(c.in).Normalize()); !reflect.DeepEqual(got, c.want) {
			t.Errorf("got %v, want %v", got, c.want)
		}
	}
}

func TestSliceToRanges(t *testing.T) {
	got := SliceToRanges([]int{1, 3, 4, 5, 9, 11, 12})
	if want := []Range{{1, 0}, {3, 6}, {9, 0}, {11, 13}}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}
