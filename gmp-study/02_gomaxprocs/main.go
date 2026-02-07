// 02_gomaxprocs: P(Processor)의 역할과 GOMAXPROCS의 영향을 체감하는 예제
//
// GMP 모델에서 P는 "실행 컨텍스트"이다.
//   G (Goroutine) → 실행할 작업 (C++의 태스크/코루틴)
//   M (Machine)   → OS thread (C++의 std::thread / pthread)
//   P (Processor) → 스케줄링 컨텍스트. G를 M에 연결하는 중재자
//
// P가 없으면 G는 실행될 수 없다. M이 아무리 많아도 P가 없으면 무용지물.
// GOMAXPROCS = P의 개수 = 동시에 Go 코드를 실행할 수 있는 최대 OS thread 수
//
// C++ 비유:
//   P는 스레드풀의 worker 슬롯과 유사하다.
//   스레드풀 크기를 4로 설정하면 동시에 4개 태스크만 실행 → GOMAXPROCS=4와 같은 효과
//   차이점: Go는 런타임이 자동으로 이 풀을 관리
//
// 실제 런타임 소스 참조:
//   src/runtime/runtime2.go:773  → type p struct
//   src/runtime/proc.go          → procresize() 함수가 P 개수를 조절
//   P.runq                       → 각 P가 가진 로컬 런큐 (크기 256)

package main

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	fmt.Println("=== 02. GOMAXPROCS와 P의 역할 ===")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 1: GOMAXPROCS에 따른 CPU-bound 작업 성능 변화
	// CPU-bound 작업은 P 개수에 직접적으로 영향을 받는다.
	// P가 1개면 → 하나의 OS thread만 Go 코드를 실행 → 사실상 싱글스레드
	// -------------------------------------------------------
	fmt.Println("[실험 1] GOMAXPROCS에 따른 CPU-bound 성능")
	fmt.Printf("  시스템 논리 CPU: %d\n\n", runtime.NumCPU())

	// CPU-bound 작업: 소수 판별
	isPrimeWork := func() int64 {
		count := int64(0)
		for n := 2; n < 50000; n++ {
			prime := true
			for i := 2; i*i <= n; i++ {
				if n%i == 0 {
					prime = false
					break
				}
			}
			if prime {
				count++
			}
		}
		return count
	}

	numWorkers := 8
	for _, procs := range []int{1, 2, 4, runtime.NumCPU()} {
		prev := runtime.GOMAXPROCS(procs)

		start := time.Now()
		var wg sync.WaitGroup
		var total atomic.Int64

		wg.Add(numWorkers)
		for w := 0; w < numWorkers; w++ {
			go func() {
				defer wg.Done()
				total.Add(isPrimeWork())
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)

		fmt.Printf("  GOMAXPROCS=%d → worker %d개 완료: %v (소수 합계: %d)\n",
			procs, numWorkers, elapsed, total.Load())

		runtime.GOMAXPROCS(prev)
	}
	fmt.Println()
	fmt.Println("  → P가 많을수록 CPU-bound 작업이 진짜 병렬로 실행됨")
	fmt.Println("  → GOMAXPROCS=1이면 goroutine이 아무리 많아도 한 번에 하나만 실행")
	fmt.Println("  → C++ 스레드풀 크기를 1로 줄인 것과 동일한 효과")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 2: I/O-bound 작업에서의 GOMAXPROCS
	// I/O 대기 중인 goroutine은 P를 점유하지 않으므로,
	// GOMAXPROCS가 작아도 I/O-bound에는 큰 영향이 없다.
	// 이것이 C++ 스레드풀과의 핵심 차이!
	//
	// C++: I/O 블로킹하면 스레드가 통째로 점유됨 → 스레드풀 고갈
	// Go:  I/O 블로킹하면 M이 P를 반납 → 다른 G가 그 P를 사용
	// -------------------------------------------------------
	fmt.Println("[실험 2] I/O-bound vs CPU-bound에서 GOMAXPROCS 영향")

	runtime.GOMAXPROCS(1) // P를 1개로 제한!

	// I/O-bound: time.Sleep은 내부적으로 netpoll/timer를 사용해 P를 반납
	start := time.Now()
	var wg2 sync.WaitGroup
	numIO := 100
	wg2.Add(numIO)
	for i := 0; i < numIO; i++ {
		go func() {
			defer wg2.Done()
			time.Sleep(50 * time.Millisecond) // I/O 대기 시뮬레이션
		}()
	}
	wg2.Wait()
	ioTime := time.Since(start)

	runtime.GOMAXPROCS(runtime.NumCPU()) // 원복
	fmt.Printf("  GOMAXPROCS=1에서 I/O goroutine %d개 (각 50ms sleep): %v\n",
		numIO, ioTime)
	fmt.Println("  → 50ms에 가깝다면 성공! P=1이어도 I/O 대기는 병렬로 처리됨")
	fmt.Println("  → 이유: sleep 중인 G는 P를 점유하지 않음 (netpoll로 이동)")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 3: P의 로컬 런큐 확인
	// 각 P는 크기 256의 로컬 런큐를 가진다.
	// goroutine을 생성하면 현재 P의 로컬 런큐에 먼저 넣고,
	// 넘치면 글로벌 런큐로 이동한다.
	//
	// 소스 참조: src/runtime/runtime2.go → p.runq [256]guintptr
	// -------------------------------------------------------
	fmt.Println("[실험 3] P의 구조 (런타임 소스 해설)")
	fmt.Println()
	fmt.Println("  각 P가 가진 핵심 필드들 (src/runtime/runtime2.go:773):")
	fmt.Println("  ┌──────────────────────────────────────────────────────────┐")
	fmt.Println("  │ type p struct {                                         │")
	fmt.Println("  │   id       int32      // P의 고유 ID (0 ~ GOMAXPROCS-1)│")
	fmt.Println("  │   status   uint32     // pidle/prunning/psyscall/...   │")
	fmt.Println("  │   m        muintptr   // 현재 이 P에 연결된 M (OS thread)│")
	fmt.Println("  │   runq     [256]uint  // 로컬 런큐 (ring buffer)       │")
	fmt.Println("  │   runnext  guintptr   // 다음에 실행할 G (우선순위 높음) │")
	fmt.Println("  │   mcache   *mcache    // 메모리 할당 캐시              │")
	fmt.Println("  │ }                                                       │")
	fmt.Println("  └──────────────────────────────────────────────────────────┘")
	fmt.Println()
	fmt.Println("  GMP 관계도:")
	fmt.Println("  ┌─────┐    ┌─────┐    ┌─────┐")
	fmt.Println("  │  G  │    │  G  │    │  G  │  ... (수십만 개 가능)")
	fmt.Println("  └──┬──┘    └──┬──┘    └──┬──┘")
	fmt.Println("     │          │          │")
	fmt.Println("  ┌──▼──────────▼──┐  ┌───▼────────────┐")
	fmt.Println("  │   P0 (runq)    │  │   P1 (runq)    │  ... (GOMAXPROCS개)")
	fmt.Println("  └──────┬─────────┘  └──────┬─────────┘")
	fmt.Println("         │                   │")
	fmt.Println("  ┌──────▼──┐         ┌──────▼──┐")
	fmt.Println("  │  M (OS) │         │  M (OS) │         ... (필요시 생성)")
	fmt.Println("  └─────────┘         └─────────┘")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 4: 런타임 GOMAXPROCS 동적 변경
	// Go는 런타임 중에도 P 개수를 변경할 수 있다!
	// procresize()가 호출되어 P를 추가/제거한다.
	// C++에서는 스레드풀 크기 변경이 일반적으로 까다로움.
	// -------------------------------------------------------
	fmt.Println("[실험 4] 런타임 중 GOMAXPROCS 동적 변경")

	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			default:
				// busy work
				_ = isPrimeWork()
			}
		}
	}()

	for _, p := range []int{1, 2, 4, runtime.NumCPU()} {
		old := runtime.GOMAXPROCS(p)
		fmt.Printf("  GOMAXPROCS: %d → %d (goroutines: %d)\n",
			old, p, runtime.NumGoroutine())
		time.Sleep(10 * time.Millisecond) // 변경이 반영되도록
	}
	close(done)
	fmt.Println("  → 런타임 중에도 P 개수를 자유롭게 변경 가능!")
	fmt.Println("  → 내부적으로 procresize()가 STW(Stop-The-World) 후 P 배열을 재구성")
}
