// 01_goroutine_vs_thread: Goroutine과 OS Thread의 근본적 차이를 체감하는 예제
//
// C++ 게임서버에서 std::thread를 수천 개 만들면 OOM이나 성능 저하가 발생한다.
// Go의 goroutine은 왜 수십만 개를 만들어도 괜찮을까?
//
// 핵심: goroutine은 유저스페이스 스레드이다.
//   - 초기 스택: 2KB (OS thread는 보통 1~8MB)
//   - 컨텍스트 스위칭: OS 커널을 거치지 않음 (수십 ns vs 수 μs)
//   - Go 런타임이 직접 스케줄링 (M:N 모델)
//
// 실제 런타임 소스 참조:
//   src/runtime/runtime2.go:473  → type g struct (goroutine 구조체)
//   src/runtime/proc.go          → newproc() 함수가 goroutine을 생성
//   src/runtime/stack.go         → 스택 성장/축소 로직
//
// C++ 비유:
//   std::thread → OS thread 1:1 매핑 (pthread_create)
//   goroutine   → Go 런타임의 경량 태스크, 여러 goroutine이 하나의 OS thread 위에서 실행

package main

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	fmt.Println("=== 01. Goroutine vs OS Thread ===")
	fmt.Printf("논리 CPU 수: %d\n", runtime.NumCPU())
	fmt.Printf("현재 GOMAXPROCS: %d\n", runtime.GOMAXPROCS(0))
	fmt.Println()

	// -------------------------------------------------------
	// 실험 1: goroutine 10만 개 생성 → 메모리/시간 측정
	// C++에서 std::thread 10만 개를 만들면? → 대부분의 시스템에서 실패.
	// 이유: 각 OS thread가 최소 1MB 스택 → 10만 × 1MB = 100GB
	// goroutine: 각 2KB 스택 → 10만 × 2KB = ~200MB (실제론 더 적음)
	// -------------------------------------------------------
	fmt.Println("[실험 1] goroutine 100,000개 생성")

	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)
	startTime := time.Now()

	const numGoroutines = 100_000
	var wg sync.WaitGroup
	var counter atomic.Int64

	wg.Add(numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			// 간단한 작업: 카운터 증가
			counter.Add(1)
			// 일부러 약간 대기해서 동시에 살아있는 goroutine 수를 늘림
			runtime.Gosched() // 스케줄러에게 양보 (C++의 std::this_thread::yield()와 유사)
		}()
	}

	// 모든 goroutine이 생성된 직후의 상태
	fmt.Printf("  현재 goroutine 수: %d\n", runtime.NumGoroutine())
	fmt.Printf("  현재 OS thread 수 (근사치): GOMAXPROCS=%d + 약간의 sysmon/GC thread\n",
		runtime.GOMAXPROCS(0))

	wg.Wait()
	elapsed := time.Since(startTime)

	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	fmt.Printf("  완료! 카운터: %d\n", counter.Load())
	fmt.Printf("  소요 시간: %v\n", elapsed)
	fmt.Printf("  힙 할당량 변화: %.2f MB\n",
		float64(memAfter.TotalAlloc-memBefore.TotalAlloc)/1024/1024)
	fmt.Printf("  GC 횟수: %d\n", memAfter.NumGC-memBefore.NumGC)
	fmt.Println()

	// -------------------------------------------------------
	// 실험 2: goroutine의 스택 성장 관찰
	// Go의 goroutine 스택은 2KB에서 시작해서 필요하면 자동 확장된다.
	// 이것이 가능한 이유: 연속 스택(contiguous stack) + 컴파일러가 삽입하는 스택 체크
	//
	// C++에서는 스택 크기가 thread 생성 시 고정 (pthread_attr_setstacksize)
	// Go에서는 런타임이 동적으로 관리 → 메모리 효율 극대화
	//
	// 소스 참조: src/runtime/stack.go → newstack() / copystack()
	// -------------------------------------------------------
	fmt.Println("[실험 2] goroutine 스택 자동 성장")

	done := make(chan struct{})
	go func() {
		// 재귀로 스택을 키워본다
		var recurse func(depth int)
		recurse = func(depth int) {
			// 스택에 큰 변수를 할당해서 스택 성장을 유도
			var buf [1024]byte
			buf[0] = byte(depth)
			_ = buf

			if depth < 100 {
				recurse(depth + 1)
			}
		}
		recurse(0)
		close(done)
	}()
	<-done

	fmt.Println("  재귀 깊이 100 × 1KB 로컬변수 → goroutine이 자동으로 스택을 확장함")
	fmt.Println("  C++에서는 스택 오버플로우가 날 수 있는 패턴이지만,")
	fmt.Println("  Go는 런타임이 감지하고 더 큰 스택을 할당 후 복사(copystack)")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 3: goroutine 생성 비용 벤치마크
	// C++에서 std::thread 생성: ~수십 μs (커널 호출 포함)
	// Go goroutine 생성: ~수백 ns (유저스페이스)
	// -------------------------------------------------------
	fmt.Println("[실험 3] goroutine 생성 비용 측정")

	const iterations = 1_000_000
	start := time.Now()
	var wg2 sync.WaitGroup
	wg2.Add(iterations)
	for i := 0; i < iterations; i++ {
		go func() {
			wg2.Done()
		}()
	}
	wg2.Wait()
	perGoroutine := time.Since(start) / iterations

	fmt.Printf("  goroutine %d개 생성+실행+종료\n", iterations)
	fmt.Printf("  개당 평균: %v\n", perGoroutine)
	fmt.Println("  (C++ std::thread는 보통 10~50μs/개, goroutine은 수백 ns)")
	fmt.Println()

	// -------------------------------------------------------
	// 핵심 정리
	// -------------------------------------------------------
	fmt.Println("=== 핵심 요약 ===")
	fmt.Println("┌─────────────────┬──────────────────┬──────────────────┐")
	fmt.Println("│                 │ C++ std::thread  │ Go goroutine     │")
	fmt.Println("├─────────────────┼──────────────────┼──────────────────┤")
	fmt.Println("│ 매핑            │ 1:1 (OS thread)  │ M:N (유저스페이스)│")
	fmt.Println("│ 초기 스택       │ 1~8 MB           │ 2 KB             │")
	fmt.Println("│ 스택 성장       │ 고정             │ 동적 (자동 확장)  │")
	fmt.Println("│ 생성 비용       │ 10~50 μs         │ ~수백 ns         │")
	fmt.Println("│ 컨텍스트 스위칭 │ ~1-10 μs (커널)  │ ~수십 ns (유저)  │")
	fmt.Println("│ 10만 개 생성    │ OOM 가능         │ ~200 MB          │")
	fmt.Println("└─────────────────┴──────────────────┴──────────────────┘")
}
