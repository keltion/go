// 03_scheduler: Go 스케줄러의 협력적/선점적 스케줄링을 관찰하는 예제
//
// Go 스케줄러의 스케줄링 시점 (G가 P를 양보하는 순간):
//
// 1. 협력적 스케줄링 (Cooperative):
//    - 채널 send/recv에서 블로킹
//    - time.Sleep 등 I/O 대기
//    - runtime.Gosched() 명시적 양보
//    - 함수 호출 시 스택 체크 (goroutine의 함수 프롤로그)
//    → C++ 코루틴(co_await)과 비슷한 개념
//
// 2. 선점적 스케줄링 (Preemptive, Go 1.14+):
//    - 10ms 이상 실행한 goroutine은 비동기 선점 (시그널 기반)
//    - sysmon이 감시하여 SIGURG 시그널로 선점
//    → C++에서는 OS가 타임슬라이스로 선점하는 것과 유사하지만,
//      Go는 유저스페이스에서 처리
//
// 소스 참조:
//   src/runtime/proc.go     → schedule(), findRunnable()
//   src/runtime/preempt.go  → 비동기 선점 로직
//   src/runtime/proc.go     → sysmon() 함수 (감시 스레드)

package main

import (
	"fmt"
	"runtime"
	"sync"
	"time"
)

func main() {
	fmt.Println("=== 03. 스케줄러 동작: 협력적 vs 선점적 ===")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 1: 협력적 스케줄링 관찰
	// runtime.Gosched()를 호출하면 현재 G가 자발적으로 P를 양보
	// 이는 schedule() → findRunnable()를 거쳐 다음 G를 찾는 과정
	//
	// C++ 비유: SwitchToFiber() 또는 co_yield
	// -------------------------------------------------------
	fmt.Println("[실험 1] 협력적 스케줄링 - Gosched()")
	runtime.GOMAXPROCS(1) // P=1로 강제하여 순서를 명확히 관찰

	var order []string
	var mu sync.Mutex
	appendOrder := func(s string) {
		mu.Lock()
		order = append(order, s)
		mu.Unlock()
	}

	done := make(chan struct{})

	go func() {
		for i := 0; i < 3; i++ {
			appendOrder(fmt.Sprintf("A-%d", i))
			runtime.Gosched() // 양보! → 스케줄러가 B를 실행할 기회
		}
		done <- struct{}{}
	}()

	go func() {
		for i := 0; i < 3; i++ {
			appendOrder(fmt.Sprintf("B-%d", i))
			runtime.Gosched() // 양보! → 스케줄러가 A를 실행할 기회
		}
		done <- struct{}{}
	}()

	<-done
	<-done

	fmt.Printf("  실행 순서: %v\n", order)
	fmt.Println("  → GOMAXPROCS=1에서 Gosched()로 번갈아 실행")
	fmt.Println("  → Gosched() 없으면 한 goroutine이 루프를 다 끝낸 후 다른 것이 실행될 수 있음")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 2: 함수 호출에서의 협력적 스케줄링 포인트
	// Go 컴파일러는 함수 프롤로그에 스택 체크 코드를 삽입한다.
	// 이 스택 체크가 스케줄링 포인트로도 작동한다.
	// → 함수 호출이 많은 코드는 자연스럽게 양보 기회가 많음
	//
	// src/runtime/stack.go → morestack() → 스택 확장 + 선점 체크
	// -------------------------------------------------------
	fmt.Println("[실험 2] 함수 호출 = 암묵적 스케줄링 포인트")
	runtime.GOMAXPROCS(1)

	start := time.Now()
	blocker := make(chan struct{})

	// 함수 호출이 있는 goroutine
	go func() {
		sum := 0
		for i := 0; i < 1_000_000; i++ {
			sum += computeSomething(i) // 함수 호출 → 스케줄링 포인트
		}
		close(blocker)
	}()

	// 메인 goroutine이 블록되지 않고 진행할 수 있는지 체크
	ticker := time.NewTicker(1 * time.Millisecond)
	ticks := 0
loop:
	for {
		select {
		case <-ticker.C:
			ticks++
		case <-blocker:
			break loop
		}
	}
	ticker.Stop()
	fmt.Printf("  함수 호출 루프 동안 메인 goroutine tick 횟수: %d (%v)\n",
		ticks, time.Since(start))
	fmt.Println("  → tick이 있다 = 함수 호출 시점에 스케줄링이 발생해 메인이 실행됨")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 3: 선점적 스케줄링 (Go 1.14+)
	// 무한 루프처럼 함수 호출이 없는 코드도 10ms 후 선점된다.
	// sysmon 스레드가 10ms 이상 실행 중인 G를 감지하면
	// SIGURG 시그널을 보내 비동기적으로 선점한다.
	//
	// Go 1.14 이전: 함수 호출 없는 tight loop은 다른 goroutine을 굶김
	// Go 1.14 이후: 시그널 기반 비동기 선점으로 해결
	//
	// 소스 참조:
	//   src/runtime/signal_unix.go → doSigPreempt()
	//   src/runtime/preempt.go     → asyncPreempt()
	// -------------------------------------------------------
	fmt.Println("[실험 3] 선점적 스케줄링 (Go 1.14+) - tight loop도 선점됨")
	runtime.GOMAXPROCS(1)

	preempted := make(chan struct{})
	go func() {
		// 의도적으로 함수 호출 없는 tight loop
		// Go 1.14+ 에서는 sysmon이 SIGURG로 선점
		x := 0
		for i := 0; i < 1_000_000_000; i++ {
			x += i
		}
		_ = x
		close(preempted)
	}()

	// 메인 goroutine이 실행 기회를 얻는지 확인
	select {
	case <-preempted:
		fmt.Println("  tight loop goroutine 완료")
	case <-time.After(3 * time.Second):
		fmt.Println("  3초 타임아웃 (tight loop이 여전히 선점되지 않는 경우)")
	}

	// time.After 자체가 별도 goroutine/timer이므로, 이것이 실행되었다는 것은
	// tight loop이 선점되었다는 증거
	fmt.Println("  → 이 메시지가 보인다면 메인 goroutine이 선점을 통해 실행 기회를 얻은 것!")
	fmt.Println("  → Go 1.14 이전에는 이 코드가 영원히 블록될 수 있었음")
	fmt.Println()

	runtime.GOMAXPROCS(runtime.NumCPU()) // 원복

	// -------------------------------------------------------
	// 실험 4: 스케줄링 흐름 시각화
	// -------------------------------------------------------
	fmt.Println("[정리] Go 스케줄러의 schedule() 흐름")
	fmt.Println()
	fmt.Println("  schedule() 호출 시점:")
	fmt.Println("  ┌─────────────────────────────────┐")
	fmt.Println("  │ 1. 채널 블록 (chan send/recv)    │ ← 가장 흔함 (게임서버 메시지 처리)")
	fmt.Println("  │ 2. I/O 대기 (네트워크/파일)      │ ← netpoller가 처리")
	fmt.Println("  │ 3. time.Sleep / Timer            │")
	fmt.Println("  │ 4. sync.Mutex 경합               │")
	fmt.Println("  │ 5. runtime.Gosched()             │ ← 명시적 양보")
	fmt.Println("  │ 6. 함수 호출 프롤로그             │ ← 컴파일러가 삽입")
	fmt.Println("  │ 7. GC (STW, 마킹 지원)           │")
	fmt.Println("  │ 8. 비동기 선점 (10ms 초과 시)    │ ← sysmon → SIGURG")
	fmt.Println("  └─────────────────────────────────┘")
	fmt.Println()
	fmt.Println("  findRunnable() 실행 순서:")
	fmt.Println("  1. P.runnext 확인 (가장 최근 생성된 G, 캐시 친화적)")
	fmt.Println("  2. P.runq 로컬 런큐 확인")
	fmt.Println("  3. 글로벌 런큐 확인 (61번에 1번씩, starvation 방지)")
	fmt.Println("  4. netpoll 확인 (I/O 완료된 G)")
	fmt.Println("  5. 다른 P에서 work stealing")
	fmt.Println("  6. 없으면 M을 park (sleep) → idle 상태")
}

//go:noinline
func computeSomething(x int) int {
	return x * x % 997
}
