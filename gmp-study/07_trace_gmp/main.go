// 07_trace_gmp: runtime/trace로 GMP 동작을 실제로 시각화하는 예제
//
// Go에는 강력한 내장 트레이싱 도구가 있다:
//   - runtime/trace: goroutine 스케줄링, syscall, GC 등을 추적
//   - go tool trace: 브라우저에서 타임라인으로 시각화
//
// 이 예제를 실행하면 trace.out 파일이 생성되고,
// `go tool trace trace.out`으로 브라우저에서 GMP 동작을 볼 수 있다.
//
// 트레이스에서 볼 수 있는 것:
//   - Proc (P): 각 P의 타임라인 → 어떤 G가 실행 중인지
//   - Goroutine: 각 G의 상태 전이 (running/waiting/runnable)
//   - Syscall: M이 syscall에 진입/복귀하는 시점
//   - GC: STW 시점과 지속시간
//   - Network: netpoller 이벤트
//
// C++ 비유:
//   Tracy Profiler나 Intel VTune에서 스레드 타임라인 보는 것과 유사
//   하지만 Go trace는 goroutine 레벨로 훨씬 세밀함
//
// 사용법:
//   go run main.go              → trace.out 생성
//   go tool trace trace.out     → 브라우저에서 시각화
//
// SCHEDTRACE 환경변수로도 스케줄러 상태를 콘솔에 출력 가능:
//   GODEBUG=schedtrace=1000 go run main.go
//   → 1초마다 P/M/G 상태를 stderr로 출력

package main

import (
	"fmt"
	"os"
	"runtime"
	"runtime/trace"
	"sync"
	"time"
)

func main() {
	fmt.Println("=== 07. runtime/trace로 GMP 시각화 ===")
	fmt.Println()

	// -------------------------------------------------------
	// 트레이스 파일 생성
	// -------------------------------------------------------
	f, err := os.Create("trace.out")
	if err != nil {
		fmt.Fprintf(os.Stderr, "trace 파일 생성 실패: %v\n", err)
		os.Exit(1)
	}
	defer f.Close()

	if err := trace.Start(f); err != nil {
		fmt.Fprintf(os.Stderr, "trace 시작 실패: %v\n", err)
		os.Exit(1)
	}
	defer trace.Stop()

	fmt.Println("트레이싱 시작...")
	fmt.Printf("GOMAXPROCS: %d\n", runtime.GOMAXPROCS(0))
	fmt.Println()

	// -------------------------------------------------------
	// 시나리오 1: CPU-bound goroutine들 → P 타임라인에서 관찰
	// trace에서 보면: 각 Proc에 G가 번갈아 실행되는 것이 보임
	// -------------------------------------------------------
	fmt.Println("[시나리오 1] CPU-bound 작업 → Proc 타임라인 관찰용")

	var wg sync.WaitGroup
	numCPUWorkers := runtime.GOMAXPROCS(0) * 2

	wg.Add(numCPUWorkers)
	for i := 0; i < numCPUWorkers; i++ {
		go func(id int) {
			defer wg.Done()
			// 각 goroutine에 고유한 작업량을 줘서 trace에서 구분 가능
			sum := 0
			for j := 0; j < 5_000_000; j++ {
				sum += j
			}
			_ = sum
		}(i)
	}
	wg.Wait()
	fmt.Printf("  CPU workers %d개 완료\n", numCPUWorkers)

	// -------------------------------------------------------
	// 시나리오 2: I/O + CPU 혼합 → 스케줄링 전환 관찰
	// trace에서: goroutine이 sleep에서 깨어나 runnable→running 전이
	// -------------------------------------------------------
	fmt.Println("[시나리오 2] I/O + CPU 혼합 → 스케줄링 전환 관찰용")

	wg.Add(10)
	for i := 0; i < 10; i++ {
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				// CPU 작업
				sum := 0
				for k := 0; k < 1_000_000; k++ {
					sum += k
				}
				_ = sum
				// I/O 대기 (timer)
				time.Sleep(5 * time.Millisecond)
			}
		}(i)
	}
	wg.Wait()
	fmt.Println("  I/O+CPU 혼합 작업 완료")

	// -------------------------------------------------------
	// 시나리오 3: 채널 통신 → goroutine 간 의존성 관찰
	// trace에서: 채널 send에서 block → 다른 G가 recv → 원래 G가 unblock
	// -------------------------------------------------------
	fmt.Println("[시나리오 3] 채널 파이프라인 → goroutine 의존성 관찰용")

	// 3단계 파이프라인: generator → processor → aggregator
	stage1 := make(chan int, 10)
	stage2 := make(chan int, 10)
	done := make(chan struct{})

	// Generator
	go func() {
		for i := 0; i < 100; i++ {
			stage1 <- i
		}
		close(stage1)
	}()

	// Processor (여러 worker)
	var procWg sync.WaitGroup
	for w := 0; w < 3; w++ {
		procWg.Add(1)
		go func() {
			defer procWg.Done()
			for v := range stage1 {
				// CPU 작업
				result := v * v
				stage2 <- result
			}
		}()
	}

	go func() {
		procWg.Wait()
		close(stage2)
	}()

	// Aggregator
	go func() {
		total := 0
		for v := range stage2 {
			total += v
		}
		_ = total
		close(done)
	}()

	<-done
	fmt.Println("  채널 파이프라인 완료")

	// -------------------------------------------------------
	// 시나리오 4: GC 관찰
	// trace에서: STW(Stop-The-World) 구간이 보임
	// -------------------------------------------------------
	fmt.Println("[시나리오 4] GC 트리거 → STW 관찰용")

	var slices [][]byte
	for i := 0; i < 100; i++ {
		slices = append(slices, make([]byte, 1024*1024)) // 1MB씩 할당
	}
	runtime.GC() // 명시적 GC
	slices = nil
	runtime.GC()
	fmt.Println("  GC 완료")

	fmt.Println()
	fmt.Println("트레이싱 완료!")
	fmt.Println()

	// -------------------------------------------------------
	// 트레이스 분석 가이드
	// -------------------------------------------------------
	fmt.Println("=== trace.out 분석 방법 ===")
	fmt.Println()
	fmt.Println("  1. 트레이스 파일로 시각화:")
	fmt.Println("     $ go tool trace trace.out")
	fmt.Println("     → 브라우저가 열리며 타임라인 표시")
	fmt.Println()
	fmt.Println("  2. 타임라인에서 볼 것:")
	fmt.Println("     ┌─ PROCS ──────────────────────────────────────┐")
	fmt.Println("     │ Proc 0: [G1 실행][G3 실행][G1 실행]...      │")
	fmt.Println("     │ Proc 1: [G2 실행][G4 실행][syscall]...      │")
	fmt.Println("     │ Proc 2: [G5 실행][idle][G6 실행]...         │")
	fmt.Println("     ├─ GOROUTINES ─────────────────────────────────┤")
	fmt.Println("     │ G1: [running][chan block][runnable][running] │")
	fmt.Println("     │ G2: [running][syscall][running][sleep]...   │")
	fmt.Println("     ├─ GC ─────────────────────────────────────────┤")
	fmt.Println("     │ [STW mark][concurrent mark][STW sweep]      │")
	fmt.Println("     └──────────────────────────────────────────────┘")
	fmt.Println()
	fmt.Println("  3. SCHEDTRACE로 콘솔에서 스케줄러 상태 확인:")
	fmt.Println("     $ GODEBUG=schedtrace=1000 go run main.go")
	fmt.Println("     SCHED 0ms: gomaxprocs=4 idleprocs=2 threads=5 ...")
	fmt.Println("     각 필드 의미:")
	fmt.Println("       gomaxprocs = P 개수")
	fmt.Println("       idleprocs  = idle 상태인 P 수")
	fmt.Println("       threads    = M(OS thread) 총 수")
	fmt.Println("       idlethreads= idle M 수")
	fmt.Println("       runqueue   = 글로벌 런큐의 G 수")
	fmt.Println("       [N N N N]  = 각 P의 로컬 런큐 G 수")
	fmt.Println()
	fmt.Println("  4. SCHEDDETAIL로 더 자세한 정보:")
	fmt.Println("     $ GODEBUG=schedtrace=1000,scheddetail=1 go run main.go")
	fmt.Println("     → 각 P, M, G의 상세 상태를 출력")
}
