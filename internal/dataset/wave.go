package dataset

// The original Python gauge uses the host libm. Go's math.Sin can differ
// by one ulp, which changes the bytes and can change a floor or ceil result.
// Evaluate one shared time grid per batch, never one cgo call per sample.

/*
#cgo LDFLAGS: -lm
#include <math.h>
static void gauge(double *dst, long long first, int n) {
    for (int i = 0; i < n; i++) {
        long long k = first + i;
        dst[i] = sin(k * 0.0007) * 100 + k % 53;
    }
}
*/
import "C"

import "unsafe"

func gaugeGrid(dst []float64, first int) {
	C.gauge((*C.double)(unsafe.Pointer(&dst[0])), C.longlong(first), C.int(len(dst)))
}
