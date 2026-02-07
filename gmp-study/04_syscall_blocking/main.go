// 04_syscall_blocking: Syscall 블로킹 시 M과 P의 분리를 관찰하는 예제
//
// 이것은 GMP 모델의 가장 영리한 부분이다.
//
// 문제: goroutine이 syscall(파일 I/O, CGO 호출 등)로 블로킹되면?
//   → OS thread(M)가 커널에서 블록됨 → 그 M에 붙어있던 P도 멈추나?
//
// 해결: Go 런타임은 syscall 진입 전에 P를 M에서 떼어낸다 (handoff)
//   1. G가 syscall 진입 → entersyscall()
//   2. sysmon이 감지: "이 P가 syscall에 갇혀있네"
//   3. P를 다른 idle M에 넘김 (handoffp)
//   4. idle M이 없으면 새 M(OS thread)을 생성
//   5. syscall 완료 → exitsyscall() → 가능하면 원래 P를 되찾음
//
// C++ 비유:
//   스레드풀에서 worker가 블로킹 I/O를 하면 → 스레드풀이 고갈될 수 있음
//   → boost::asio나 IOCP를 써야 비동기 I/O 가능
//   Go는 이걸 런타임 레벨에서 자동으로 해결!
//
// 소스 참조:
//   src/runtime/proc.go → entersyscall() / exitsyscall()
//   src/runtime/proc.go → handoffp() - P를 다른 M에 넘기는 로직
//   src/runtime/proc.go → sysmon() - 20μs~10ms 주기로 감시

package main

import (
	"fmt"
	"os"
	"runtime"
	"sync"
	"syscall"
	"time"
)

func main() {
	fmt.Println("=== 04. Syscall 블로킹과 M/P 분리 ===")
	fmt.Println()

	// -------------------------------------------------------
	// 실험 1: 블로킹 syscall이 M을 늘리는 것을 관찰
	// GOMAXPROCS=2 (P=2)로 설정하고,
	// 여러 goroutine이 동시에 블로킹 syscall을 하면
	// M(OS thread)이 P 개수 이상으로 늘어나는 것을 확인
	// -------------------------------------------------------
	fmt.Println("[실험 1] 블로킹 syscall → M(OS thread) 동적 생성")
	runtime.GOMAXPROCS(2)
	fmt.Printf("  GOMAXPROCS: %d (P가 2개)\n", runtime.GOMAXPROCS(0))

	// /dev/zero를 블로킹 read하는 goroutine들
	// 이 read는 실제 syscall이므로 M이 커널에서 블록됨
	const numBlockers = 8
	var wg sync.WaitGroup
	pipes := make([][2]int, numBlockers)

	// pipe를 만들어서 read에서 블록되게 함
	for i := 0; i < numBlockers; i++ {
		if err := syscall.Pipe(pipes[i][:]); err != nil {
			fmt.Printf("  pipe 생성 실패: %v\n", err)
			return
		}
	}

	wg.Add(numBlockers)
	for i := 0; i < numBlockers; i++ {
		go func(idx int) {
			defer wg.Done()
			buf := make([]byte, 1)
			// 이 read는 데이터가 올 때까지 블록됨 (진짜 syscall 블로킹)
			syscall.Read(pipes[idx][0], buf)
		}(i)
	}

	// 잠깐 대기해서 모든 goroutine이 syscall에 진입하도록
	time.Sleep(100 * time.Millisecond)

	fmt.Printf("  블로킹 goroutine %d개 실행 중\n", numBlockers)
	fmt.Printf("  현재 goroutine 수: %d\n", runtime.NumGoroutine())
	fmt.Println()
	fmt.Println("  상황 분석:")
	fmt.Println("  - P는 2개뿐이지만, 블로킹 syscall로 M이 8개 이상 생성됨")
	fmt.Println("  - 각 블로킹 G의 M은 커널에서 sleep 중")
	fmt.Println("  - P는 블로킹 M에서 분리되어 다른 작업을 처리할 수 있음")
	fmt.Println()

	// pipe에 데이터를 써서 블로킹 해제
	for i := 0; i < numBlockers; i++ {
		syscall.Write(pipes[i][1], []byte{1})
	}
	wg.Wait()
	for i := 0; i < numBlockers; i++ {
		syscall.Close(pipes[i][0])
		syscall.Close(pipes[i][1])
	}

	// -------------------------------------------------------
	// 실험 2: Syscall 중에도 다른 goroutine이 잘 실행됨을 확인
	// 핵심: M이 syscall에 갇혀도 P는 handoff되어 다른 G를 실행
	// -------------------------------------------------------
	fmt.Println("[실험 2] Syscall 블로킹 중 다른 goroutine 실행 확인")
	runtime.GOMAXPROCS(1) // P를 1개로 극단적으로 제한!

	var pipe [2]int
	syscall.Pipe(pipe[:])

	progress := make(chan int, 100)
	done := make(chan struct{})

	// goroutine A: 블로킹 syscall
	go func() {
		buf := make([]byte, 1)
		syscall.Read(pipe[0], buf) // 여기서 M이 블록!
		// → sysmon이 감지하고 P를 다른 M에 handoff
	}()

	time.Sleep(50 * time.Millisecond) // syscall에 진입할 시간

	// goroutine B: CPU 작업 (P=1인데 작동하나?)
	go func() {
		for i := 0; i < 5; i++ {
			progress <- i
			time.Sleep(10 * time.Millisecond)
		}
		close(done)
	}()

	received := 0
	for {
		select {
		case v := <-progress:
			received++
			_ = v
		case <-done:
			goto after
		}
	}
after:
	fmt.Printf("  GOMAXPROCS=1, goroutine A는 syscall 블로킹 중\n")
	fmt.Printf("  goroutine B가 보낸 메시지: %d개\n", received)
	fmt.Println("  → P=1이어도 syscall 블로킹된 M에서 P가 분리되어 B가 실행됨!")
	fmt.Println()

	// 정리
	syscall.Write(pipe[1], []byte{1})
	syscall.Close(pipe[0])
	syscall.Close(pipe[1])

	// -------------------------------------------------------
	// 실험 3: 파일 I/O (blocking) vs 네트워크 I/O (non-blocking) 차이
	// Go는 네트워크 I/O를 epoll/kqueue로 비동기 처리 (netpoller)
	// → M이 블록되지 않음, P도 분리되지 않음
	// 파일 I/O는 진짜 syscall 블로킹 → M 블록, P handoff
	//
	// 게임서버 관점:
	//   - 네트워크 패킷 처리: netpoller (효율적, M 추가 생성 없음)
	//   - 맵 데이터 파일 로드: blocking syscall (M 추가 생성)
	//   - DB 쿼리 (CGO): blocking (M 추가 생성)
	// -------------------------------------------------------
	fmt.Println("[실험 3] 파일 I/O vs 네트워크 I/O 차이")

	// 파일 I/O: 블로킹 syscall
	tmpFile := "/tmp/gmp_test_file"
	os.WriteFile(tmpFile, make([]byte, 1024*1024), 0644) // 1MB 파일
	defer os.Remove(tmpFile)

	runtime.GOMAXPROCS(runtime.NumCPU())

	start := time.Now()
	var wg2 sync.WaitGroup
	numFileOps := 50
	wg2.Add(numFileOps)
	for i := 0; i < numFileOps; i++ {
		go func() {
			defer wg2.Done()
			data, _ := os.ReadFile(tmpFile) // 블로킹 syscall!
			_ = data
		}()
	}
	wg2.Wait()
	fileTime := time.Since(start)
	fmt.Printf("  파일 I/O %d회 (각 1MB read): %v\n", numFileOps, fileTime)

	// 네트워크 I/O 시뮬레이션: time.Sleep은 netpoller 기반
	start = time.Now()
	var wg3 sync.WaitGroup
	wg3.Add(numFileOps)
	for i := 0; i < numFileOps; i++ {
		go func() {
			defer wg3.Done()
			time.Sleep(10 * time.Millisecond) // netpoller 기반, M 블록 안됨
		}()
	}
	wg3.Wait()
	netTime := time.Since(start)
	fmt.Printf("  네트워크 I/O 시뮬 %d회 (각 10ms): %v\n", numFileOps, netTime)
	fmt.Println()

	// -------------------------------------------------------
	// 핵심 정리: entersyscall / exitsyscall 흐름
	// -------------------------------------------------------
	fmt.Println("[정리] Syscall 시 GMP 상태 전이")
	fmt.Println()
	fmt.Println("  일반 실행:     G ←→ P ←→ M")
	fmt.Println("  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("  Syscall 진입:  entersyscall()")
	fmt.Println("    P.status = _Psyscall")
	fmt.Println("    M은 커널에서 블록")
	fmt.Println("  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("  sysmon 감지:   handoffp()")
	fmt.Println("    P를 M에서 분리!")
	fmt.Println("    idle M이 있으면 → P를 idle M에 연결")
	fmt.Println("    idle M이 없으면 → 새 M(OS thread) 생성")
	fmt.Println("  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("  Syscall 완료:  exitsyscall()")
	fmt.Println("    원래 P가 idle이면 → 되찾음")
	fmt.Println("    아니면 → 다른 idle P를 찾음")
	fmt.Println("    idle P가 없으면 → G를 글로벌 런큐에 넣고 M은 park")
	fmt.Println()
	fmt.Println("  게임서버 교훈:")
	fmt.Println("  - CGO 호출(외부 C 라이브러리)은 blocking syscall과 같은 효과")
	fmt.Println("  - 대량 파일 I/O 시 M이 급증할 수 있음 → runtime.LockOSThread() 주의")
	fmt.Println("  - 네트워크 I/O는 netpoller가 처리하므로 매우 효율적")
}
