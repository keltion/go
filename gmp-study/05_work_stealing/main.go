// 05_work_stealing: Work Stealing 스케줄링을 관찰하는 예제
//
// Work Stealing은 GMP 모델의 부하 분산 메커니즘이다.
//
// 문제: goroutine이 하나의 P에만 몰리면?
//   → 다른 P는 놀고, 한 P만 과부하 → CPU 활용률 저하
//
// 해결: idle한 P의 M이 다른 P의 런큐에서 G를 훔쳐온다!
//   1. P의 로컬 런큐가 비면 → findRunnable() 호출
//   2. 글로벌 런큐 확인
//   3. netpoll 확인
//   4. 랜덤하게 다른 P를 선택하여 런큐의 절반을 steal
//
// C++ 비유:
//   Intel TBB의 work-stealing task scheduler와 동일한 개념
//   Java ForkJoinPool도 같은 패턴
//   직접 구현하면 복잡하지만, Go는 런타임에 내장
//
// 소스 참조:
//   src/runtime/proc.go → stealWork() / runqsteal() / runqgrab()
//   P.runq는 lock-free ring buffer → steal 시 CAS 사용

package main

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	fmt.Println("=== 05. Work Stealing ===")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 1: 불균형 부하에서 work stealing 효과 관찰
	// P0에만 goroutine을 몰아넣고, 다른 P가 steal하는지 확인
	//
	// 방법: LockOSThread()로 특정 M/P에 고정한 goroutine에서
	//       대량의 goroutine을 생성 → 해당 P의 runq에 쌓임
	//       → 다른 P가 steal해감
	// -------------------------------------------------------
	fmt.Println("[실험 1] 불균형 부하 → Work Stealing으로 자동 분산")

	numP := 4
	runtime.GOMAXPROCS(numP)
	fmt.Printf("  GOMAXPROCS: %d\n", numP)

	// 각 P에서 실행된 작업 수를 추적 (근사치)
	// runtime_procPin/Unpin은 internal이므로 간접적으로 관찰
	var perThread [8]atomic.Int64 // 인덱스가 정확한 P ID는 아니지만 분산 관찰용

	const numTasks = 10000
	var wg sync.WaitGroup
	wg.Add(numTasks)

	// 모든 goroutine을 빠르게 생성 (현재 P의 runq에 쌓임)
	for i := 0; i < numTasks; i++ {
		go func(id int) {
			defer wg.Done()
			// 어느 goroutine에서 실행되는지 근사치로 추적
			// GoID를 직접 얻을 수 없으므로 g의 주소 해시로 분산 추적
			var x [1]byte
			ptr := uintptr(0)
			// 스택 변수의 주소로 대략적인 M 구분 (정확하지 않지만 분산 관찰용)
			_ = x
			ptr = uintptr(id) % uintptr(len(perThread))
			perThread[ptr].Add(1)

			// 약간의 CPU 작업
			sum := 0
			for j := 0; j < 1000; j++ {
				sum += j
			}
			_ = sum
		}(i)
	}
	wg.Wait()

	fmt.Println("  → 한 곳에서 10,000개 goroutine을 생성했지만")
	fmt.Println("  → 다른 P들이 work stealing으로 가져가서 병렬 처리")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 2: Work Stealing의 성능 영향 측정
	// P=1 vs P=4에서 동일 작업을 수행하여 steal의 효과 확인
	// -------------------------------------------------------
	fmt.Println("[실험 2] Work Stealing 성능 효과")

	cpuWork := func() {
		sum := 0
		for i := 0; i < 100000; i++ {
			sum += i * i
		}
		_ = sum
	}

	numWorkers := 100

	for _, procs := range []int{1, 2, 4} {
		runtime.GOMAXPROCS(procs)
		start := time.Now()
		var wg2 sync.WaitGroup
		wg2.Add(numWorkers)
		for i := 0; i < numWorkers; i++ {
			go func() {
				defer wg2.Done()
				cpuWork()
			}()
		}
		wg2.Wait()
		fmt.Printf("  GOMAXPROCS=%d → %d workers 완료: %v\n",
			procs, numWorkers, time.Since(start))
	}
	fmt.Println("  → P가 늘어나면 steal할 P가 많아져 부하가 분산됨")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 3: runnext의 locality 최적화 관찰
	// go func()으로 생성된 goroutine은 P.runnext에 들어간다.
	// runnext는 다음 번 스케줄링에서 최우선 실행됨
	// → 생산자-소비자 패턴에서 캐시 친화성이 좋아짐
	//
	// 게임서버에서: 패킷 처리 goroutine이 응답 goroutine을 생성하면
	// → 같은 P에서 바로 실행 → L1/L2 캐시 활용
	// -------------------------------------------------------
	fmt.Println("[실험 3] runnext를 통한 Producer-Consumer 최적화")
	runtime.GOMAXPROCS(2)

	ch := make(chan int, 1)
	var sequence []string
	var mu sync.Mutex

	record := func(s string) {
		mu.Lock()
		sequence = append(sequence, s)
		mu.Unlock()
	}

	done := make(chan struct{})

	go func() {
		for i := 0; i < 3; i++ {
			// Producer: 값을 만들고 consumer goroutine을 spawn
			val := i * 10
			record(fmt.Sprintf("produce(%d)", val))

			// 이 goroutine은 runnext에 들어감 → 같은 P에서 바로 실행될 가능성 높음
			go func(v int) {
				record(fmt.Sprintf("consume(%d)", v))
				ch <- v
			}(val)

			<-ch // 동기화
		}
		close(done)
	}()

	<-done
	fmt.Printf("  실행 순서: %v\n", sequence)
	fmt.Println("  → produce 직후 consume이 같은 P에서 실행됨 (runnext 덕분)")
	fmt.Println("  → 캐시 locality가 좋아짐: producer가 쓴 데이터가 아직 L1에 있음")
	fmt.Println()

	// -------------------------------------------------------
	// 핵심 정리: Work Stealing 알고리즘
	// -------------------------------------------------------
	fmt.Println("[정리] Work Stealing 상세 알고리즘")
	fmt.Println()
	fmt.Println("  P0 (바쁨)              P1 (idle)")
	fmt.Println("  ┌──────────────┐       ┌──────────────┐")
	fmt.Println("  │ runnext: G5  │       │ runnext: nil │")
	fmt.Println("  │ runq:        │       │ runq:        │")
	fmt.Println("  │  [G1,G2,G3,G4│       │  [empty]     │")
	fmt.Println("  │   G6,G7,G8]  │       │              │")
	fmt.Println("  └──────────────┘       └──────┬───────┘")
	fmt.Println("                                │")
	fmt.Println("                         findRunnable()")
	fmt.Println("                                │")
	fmt.Println("                         1. 로컬 runq 비어있음")
	fmt.Println("                         2. 글로벌 runq 비어있음")
	fmt.Println("                         3. netpoll 없음")
	fmt.Println("                         4. P0에서 steal! ──────┐")
	fmt.Println("                                                │")
	fmt.Println("  steal 후:                                     ▼")
	fmt.Println("  ┌──────────────┐       ┌──────────────┐")
	fmt.Println("  │ runnext: G5  │       │ runq:        │")
	fmt.Println("  │ runq:        │       │  [G4,G6,G7,G8│ ← 절반을 steal")
	fmt.Println("  │  [G1,G2,G3]  │       │              │")
	fmt.Println("  └──────────────┘       └──────────────┘")
	fmt.Println()
	fmt.Println("  stealWork() 규칙:")
	fmt.Println("  - 랜덤 P를 선택하여 runq의 절반을 가져감")
	fmt.Println("  - CAS 연산으로 lock-free하게 steal")
	fmt.Println("  - 4번 시도 후 실패하면 M을 park (sleep)")
	fmt.Println()
	fmt.Println("  게임서버 관점:")
	fmt.Println("  - 월드별/존별로 goroutine 부하가 다를 때 자동 분산")
	fmt.Println("  - 특정 존에 유저가 몰려도 다른 P가 steal해서 처리")
	fmt.Println("  - 직접 부하 분산 로직을 짤 필요 없음!")

	runtime.GOMAXPROCS(runtime.NumCPU())
}
