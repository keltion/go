// 06_gameserver_actor: GMP 모델을 활용한 게임서버 패턴
//
// C++ 게임서버에서 흔한 구조:
//   - 메인 스레드 + 워커 스레드풀
//   - 각 스레드가 특정 영역(존/월드) 담당
//   - 스레드 간 통신: lock-based queue 또는 lock-free queue
//   - 문제: 스레드 수가 하드웨어에 묶임, lock 경합, 캐시 바운싱
//
// Go 게임서버에서의 대안:
//   - goroutine per entity (또는 per zone) = Actor 모델
//   - 채널 = 메시지 큐 (lock-free, GMP가 스케줄링)
//   - goroutine이 경량이므로 유저당 1개도 가능
//   - GMP가 자동으로 P개의 코어에 분산 (work stealing)
//
// 이 예제는 간단한 게임 월드를 시뮬레이션:
//   - Zone: goroutine (Actor) - 해당 존의 모든 상태를 독점 관리
//   - Player: 존에 메시지를 보내는 클라이언트
//   - 존 간 이동: 채널을 통한 메시지 패싱

package main

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"
)

// --- 메시지 타입 정의 ---

type MsgType int

const (
	MsgPlayerJoin MsgType = iota
	MsgPlayerLeave
	MsgPlayerMove
	MsgPlayerAttack
	MsgZoneTransfer // 존 이동 요청
	MsgTick         // 게임 틱
	MsgGetStatus    // 상태 조회
)

type Message struct {
	Type     MsgType
	PlayerID int
	Data     interface{}
	Reply    chan interface{} // 동기적 응답이 필요할 때
}

type Position struct {
	X, Y float64
}

type PlayerState struct {
	ID       int
	Name     string
	Position Position
	HP       int
}

// --- Zone Actor ---
// 각 Zone은 하나의 goroutine으로 실행됨
// → 내부 상태(players map)에 대한 동기화가 필요 없음!
// → C++에서 std::mutex로 보호하던 것을 goroutine 격리로 해결

type Zone struct {
	ID      int
	Name    string
	mailbox chan Message        // 메시지 큐 (채널)
	players map[int]PlayerState // 이 goroutine만 접근 → lock 불필요!
	ticker  *time.Ticker
}

func NewZone(id int, name string) *Zone {
	return &Zone{
		ID:      id,
		Name:    name,
		mailbox: make(chan Message, 256), // 버퍼 크기 = 배압(backpressure) 조절
		players: make(map[int]PlayerState),
	}
}

// Run은 Zone의 메인 루프 - 이 goroutine이 Zone의 모든 상태를 독점
// C++에서의 "zone thread"와 유사하지만:
//   - OS thread를 점유하지 않음 (GMP가 관리)
//   - 100개 존 = 100개 goroutine, 하지만 OS thread는 GOMAXPROCS개
//   - 채널 블로킹 시 P를 양보 → 다른 존이 실행됨
func (z *Zone) Run(ctx context.Context) {
	z.ticker = time.NewTicker(100 * time.Millisecond) // 10 TPS (게임 틱)
	defer z.ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case msg := <-z.mailbox:
			z.handleMessage(msg)

		case <-z.ticker.C:
			z.tick()
		}
	}
	// select에서 채널 대기 = goroutine이 P를 양보
	// → 다른 존의 goroutine이 실행될 수 있음
	// → C++ select/epoll과 비슷하지만, 코드가 훨씬 간결
}

func (z *Zone) handleMessage(msg Message) {
	switch msg.Type {
	case MsgPlayerJoin:
		state := PlayerState{
			ID:       msg.PlayerID,
			Name:     fmt.Sprintf("Player_%d", msg.PlayerID),
			Position: Position{X: rand.Float64() * 100, Y: rand.Float64() * 100},
			HP:       100,
		}
		z.players[msg.PlayerID] = state

	case MsgPlayerLeave:
		delete(z.players, msg.PlayerID)

	case MsgPlayerMove:
		if p, ok := z.players[msg.PlayerID]; ok {
			pos := msg.Data.(Position)
			p.Position = pos
			z.players[msg.PlayerID] = p
		}

	case MsgPlayerAttack:
		// 간단한 공격: 존 내 랜덤 대상에게 데미지
		if _, ok := z.players[msg.PlayerID]; ok {
			for id, target := range z.players {
				if id != msg.PlayerID {
					target.HP -= 10
					z.players[id] = target
					break
				}
			}
		}

	case MsgGetStatus:
		// 동기적 응답: Reply 채널로 현재 상태를 보냄
		// → C++에서 future/promise 패턴과 유사
		status := make(map[int]PlayerState)
		for k, v := range z.players {
			status[k] = v
		}
		msg.Reply <- status
	}
}

func (z *Zone) tick() {
	// 게임 틱: 모든 플레이어 상태 업데이트
	for id, p := range z.players {
		// 간단한 HP 회복
		if p.HP < 100 {
			p.HP++
			z.players[id] = p
		}
	}
}

// Send는 Zone에 메시지를 보내는 public 인터페이스
// 이것이 다른 goroutine에서 호출되어도 안전 → 채널이 동기화를 보장
func (z *Zone) Send(msg Message) {
	z.mailbox <- msg
}

// Query는 동기적 요청-응답 패턴
// 채널을 사용한 RPC와 유사
func (z *Zone) Query(msgType MsgType) interface{} {
	reply := make(chan interface{}, 1)
	z.mailbox <- Message{Type: msgType, Reply: reply}
	return <-reply // 응답이 올 때까지 현재 goroutine은 블록 (P 양보)
}

// --- Zone Transfer (존 이동) ---
// 존 간 이동은 채널 메시지로 구현
// C++에서는 보통 양쪽 존의 lock을 잡아야 하는 위험한 작업
// Go에서는 메시지 패싱으로 deadlock 없이 안전하게 처리

func transferPlayer(from, to *Zone, playerID int) {
	// 1. 원래 존에서 제거
	from.Send(Message{Type: MsgPlayerLeave, PlayerID: playerID})
	// 2. 새 존에 추가
	to.Send(Message{Type: MsgPlayerJoin, PlayerID: playerID})
}

// --- World: 모든 존을 관리 ---

type World struct {
	zones []*Zone
}

func NewWorld(numZones int) *World {
	w := &World{
		zones: make([]*Zone, numZones),
	}
	for i := 0; i < numZones; i++ {
		w.zones[i] = NewZone(i, fmt.Sprintf("Zone_%d", i))
	}
	return w
}

func (w *World) Start(ctx context.Context) {
	for _, z := range w.zones {
		go z.Run(ctx) // 각 존 = 하나의 goroutine actor
	}
}

func main() {
	fmt.Println("=== 06. 게임서버 Actor 패턴 (GMP 활용) ===")
	fmt.Printf("GOMAXPROCS: %d\n", runtime.GOMAXPROCS(0))
	fmt.Println()

	// -------------------------------------------------------
	// 시뮬레이션: 10개 존, 1000명 플레이어
	// -------------------------------------------------------
	const numZones = 10
	const numPlayers = 1000

	ctx, cancel := context.WithCancel(context.Background())
	world := NewWorld(numZones)
	world.Start(ctx)

	// 잠깐 대기: 존 goroutine이 시작되도록
	time.Sleep(10 * time.Millisecond)

	fmt.Printf("[시뮬레이션] %d개 존, %d명 플레이어\n", numZones, numPlayers)
	fmt.Printf("  goroutine 수: %d (존 %d + main + etc)\n",
		runtime.NumGoroutine(), numZones)
	fmt.Println()

	// 플레이어 입장
	fmt.Println("[Phase 1] 플레이어 입장")
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(numPlayers)
	for i := 0; i < numPlayers; i++ {
		go func(pid int) {
			defer wg.Done()
			zoneID := pid % numZones
			world.zones[zoneID].Send(Message{
				Type:     MsgPlayerJoin,
				PlayerID: pid,
			})
		}(i)
	}
	wg.Wait()
	time.Sleep(50 * time.Millisecond) // 메시지 처리 대기
	fmt.Printf("  %d명 입장 완료: %v\n", numPlayers, time.Since(start))
	fmt.Printf("  goroutine 수: %d\n", runtime.NumGoroutine())
	fmt.Println()

	// 상태 조회
	fmt.Println("[Phase 2] 존 상태 조회 (동기적 Query)")
	for i := 0; i < 3; i++ {
		status := world.zones[i].Query(MsgGetStatus).(map[int]PlayerState)
		fmt.Printf("  Zone_%d: 플레이어 %d명\n", i, len(status))
	}
	fmt.Println()

	// 대량 액션 시뮬레이션
	fmt.Println("[Phase 3] 대량 액션 시뮬레이션 (이동 + 공격)")
	start = time.Now()
	const numActions = 50000
	wg.Add(numActions)
	for i := 0; i < numActions; i++ {
		go func(actionID int) {
			defer wg.Done()
			playerID := actionID % numPlayers
			zoneID := playerID % numZones

			if actionID%3 == 0 {
				// 이동
				world.zones[zoneID].Send(Message{
					Type:     MsgPlayerMove,
					PlayerID: playerID,
					Data:     Position{X: rand.Float64() * 100, Y: rand.Float64() * 100},
				})
			} else {
				// 공격
				world.zones[zoneID].Send(Message{
					Type:     MsgPlayerAttack,
					PlayerID: playerID,
				})
			}
		}(i)
	}
	wg.Wait()
	time.Sleep(50 * time.Millisecond)
	fmt.Printf("  %d 액션 처리 완료: %v\n", numActions, time.Since(start))
	fmt.Println()

	// 존 이동
	fmt.Println("[Phase 4] 존 이동 (lock 없는 안전한 이동)")
	start = time.Now()
	numTransfers := 100
	wg.Add(numTransfers)
	for i := 0; i < numTransfers; i++ {
		go func(pid int) {
			defer wg.Done()
			fromZone := pid % numZones
			toZone := (pid + 1) % numZones
			transferPlayer(world.zones[fromZone], world.zones[toZone], pid)
		}(i)
	}
	wg.Wait()
	time.Sleep(50 * time.Millisecond)
	fmt.Printf("  %d건 존 이동 완료: %v\n", numTransfers, time.Since(start))
	fmt.Println()

	cancel() // 모든 존 goroutine 종료
	time.Sleep(50 * time.Millisecond)

	// -------------------------------------------------------
	// C++ vs Go 게임서버 아키텍처 비교
	// -------------------------------------------------------
	fmt.Println("=== C++ vs Go 게임서버 아키텍처 비교 ===")
	fmt.Println()
	fmt.Println("  C++ 전형적 구조:")
	fmt.Println("  ┌─────────────────────────────────────┐")
	fmt.Println("  │ Main Thread (accept)                │")
	fmt.Println("  │   └→ Worker Thread Pool (4~16개)    │")
	fmt.Println("  │       ├─ Thread 0: Zone 0,1,2 담당  │")
	fmt.Println("  │       ├─ Thread 1: Zone 3,4,5 담당  │")
	fmt.Println("  │       └─ 존 간 통신: mutex + queue  │")
	fmt.Println("  │   └→ I/O Thread (epoll/IOCP)        │")
	fmt.Println("  │   └→ DB Thread                      │")
	fmt.Println("  └─────────────────────────────────────┘")
	fmt.Println("  문제: thread 수 고정, lock 경합, 부하 편중")
	fmt.Println()
	fmt.Println("  Go Actor 구조:")
	fmt.Println("  ┌─────────────────────────────────────┐")
	fmt.Println("  │ goroutine per Zone (Actor)          │")
	fmt.Println("  │   ├─ Zone_0 goroutine (채널 기반)   │")
	fmt.Println("  │   ├─ Zone_1 goroutine (채널 기반)   │")
	fmt.Println("  │   ├─ ...                            │")
	fmt.Println("  │   └─ Zone_N goroutine               │")
	fmt.Println("  │ GMP 런타임이 P개의 코어에 자동 분배  │")
	fmt.Println("  │ Work stealing으로 부하 자동 분산     │")
	fmt.Println("  │ 네트워크: netpoller (epoll 내장)    │")
	fmt.Println("  └─────────────────────────────────────┘")
	fmt.Println("  장점: lock 없음, 자동 분산, 코드 간결")
	fmt.Println()
	fmt.Println("  핵심 차이:")
	fmt.Println("  - C++: '어느 스레드에서 실행할지' 직접 결정")
	fmt.Println("  - Go:  '무엇을 할지'만 정의, 스케줄링은 GMP에 위임")
	fmt.Println("  - C++: mutex/spinlock으로 공유 상태 보호")
	fmt.Println("  - Go:  goroutine이 상태를 독점, 채널로 통신 (CSP 모델)")
}
