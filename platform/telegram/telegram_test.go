package telegram

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/chenhg5/cc-connect/core"

	tgbot "github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
)

type testLifecycleHandler struct {
	onReady       func(core.Platform)
	onUnavailable func(core.Platform, error)
}

func (h testLifecycleHandler) OnPlatformReady(p core.Platform) {
	if h.onReady != nil {
		h.onReady(p)
	}
}

func (h testLifecycleHandler) OnPlatformUnavailable(p core.Platform, err error) {
	if h.onUnavailable != nil {
		h.onUnavailable(p, err)
	}
}

type stubBackoffTimer struct {
	ch chan time.Time
}

func immediateTimer(time.Duration) backoffTimer {
	ch := make(chan time.Time)
	close(ch)
	return &stubBackoffTimer{ch: ch}
}

func (t *stubBackoffTimer) C() <-chan time.Time {
	return t.ch
}

func (t *stubBackoffTimer) Stop() bool {
	return true
}

type stubTypingTicker struct {
	ch chan time.Time
}

func newStubTypingTicker() *stubTypingTicker {
	return &stubTypingTicker{ch: make(chan time.Time, 8)}
}

func (t *stubTypingTicker) C() <-chan time.Time {
	return t.ch
}

func (t *stubTypingTicker) Stop() {}

type stubTelegramBot struct {
	mu                   sync.Mutex
	sendMessageCalls     int
	sendPhotoCalls       int
	sendDocumentCalls    int
	sendVoiceCalls       int
	sendAudioCalls       int
	sendChatActionCalls  int
	editMessageTextCalls int
	deleteMessageCalls   int
	answerCallbackCalls  int
	setMyCommandsCalls   int
	getFileCalls         int
	setReactionCalls     int

	sendMessageParams []*tgbot.SendMessageParams

	sendErr    error
	getFileErr error
	file       *models.File
}

func newStubTelegramBot() *stubTelegramBot {
	return &stubTelegramBot{
		file: &models.File{FilePath: "files/test.dat"},
	}
}

func (b *stubTelegramBot) SendMessage(_ context.Context, params *tgbot.SendMessageParams) (*models.Message, error) {
	b.mu.Lock()
	b.sendMessageCalls++
	b.sendMessageParams = append(b.sendMessageParams, params)
	b.mu.Unlock()
	if b.sendErr != nil {
		return nil, b.sendErr
	}
	return &models.Message{ID: 99}, nil
}

func (b *stubTelegramBot) SendPhoto(_ context.Context, _ *tgbot.SendPhotoParams) (*models.Message, error) {
	b.mu.Lock()
	b.sendPhotoCalls++
	b.mu.Unlock()
	if b.sendErr != nil {
		return nil, b.sendErr
	}
	return &models.Message{ID: 99}, nil
}

func (b *stubTelegramBot) SendDocument(_ context.Context, _ *tgbot.SendDocumentParams) (*models.Message, error) {
	b.mu.Lock()
	b.sendDocumentCalls++
	b.mu.Unlock()
	if b.sendErr != nil {
		return nil, b.sendErr
	}
	return &models.Message{ID: 99}, nil
}

func (b *stubTelegramBot) SendVoice(_ context.Context, _ *tgbot.SendVoiceParams) (*models.Message, error) {
	b.mu.Lock()
	b.sendVoiceCalls++
	b.mu.Unlock()
	if b.sendErr != nil {
		return nil, b.sendErr
	}
	return &models.Message{ID: 99}, nil
}

func (b *stubTelegramBot) SendAudio(_ context.Context, _ *tgbot.SendAudioParams) (*models.Message, error) {
	b.mu.Lock()
	b.sendAudioCalls++
	b.mu.Unlock()
	if b.sendErr != nil {
		return nil, b.sendErr
	}
	return &models.Message{ID: 99}, nil
}

func (b *stubTelegramBot) SendChatAction(_ context.Context, _ *tgbot.SendChatActionParams) (bool, error) {
	b.mu.Lock()
	b.sendChatActionCalls++
	b.mu.Unlock()
	if b.sendErr != nil {
		return false, b.sendErr
	}
	return true, nil
}

func (b *stubTelegramBot) EditMessageText(_ context.Context, _ *tgbot.EditMessageTextParams) (*models.Message, error) {
	b.mu.Lock()
	b.editMessageTextCalls++
	b.mu.Unlock()
	if b.sendErr != nil {
		return nil, b.sendErr
	}
	return &models.Message{ID: 99}, nil
}

func (b *stubTelegramBot) DeleteMessage(_ context.Context, _ *tgbot.DeleteMessageParams) (bool, error) {
	b.mu.Lock()
	b.deleteMessageCalls++
	b.mu.Unlock()
	if b.sendErr != nil {
		return false, b.sendErr
	}
	return true, nil
}

func (b *stubTelegramBot) AnswerCallbackQuery(_ context.Context, _ *tgbot.AnswerCallbackQueryParams) (bool, error) {
	b.mu.Lock()
	b.answerCallbackCalls++
	b.mu.Unlock()
	return true, nil
}

func (b *stubTelegramBot) SetMyCommands(_ context.Context, _ *tgbot.SetMyCommandsParams) (bool, error) {
	b.mu.Lock()
	b.setMyCommandsCalls++
	b.mu.Unlock()
	if b.sendErr != nil {
		return false, b.sendErr
	}
	return true, nil
}

func (b *stubTelegramBot) GetFile(_ context.Context, _ *tgbot.GetFileParams) (*models.File, error) {
	b.mu.Lock()
	b.getFileCalls++
	b.mu.Unlock()
	if b.getFileErr != nil {
		return nil, b.getFileErr
	}
	return b.file, nil
}

func (b *stubTelegramBot) FileDownloadLink(f *models.File) string {
	return "https://test.example.com/file/" + f.FilePath
}

func (b *stubTelegramBot) SetMessageReaction(_ context.Context, _ *tgbot.SetMessageReactionParams) (bool, error) {
	b.mu.Lock()
	b.setReactionCalls++
	b.mu.Unlock()
	return true, nil
}

func (b *stubTelegramBot) SendMessageCallCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sendMessageCalls
}

func (b *stubTelegramBot) SentMessageParams() []*tgbot.SendMessageParams {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]*tgbot.SendMessageParams, len(b.sendMessageParams))
	copy(out, b.sendMessageParams)
	return out
}

func (b *stubTelegramBot) SendChatActionCallCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sendChatActionCalls
}

func (b *stubTelegramBot) GetFileCallCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.getFileCalls
}

func TestPlatformStart_RetriesInBackgroundUntilConnected(t *testing.T) {
	var attempts atomic.Int32
	readyCh := make(chan struct{}, 1)
	stubBot := newStubTelegramBot()
	me := &models.User{ID: 42, Username: "mybot"}

	p := &Platform{
		token:      "token",
		httpClient: &http.Client{},
		newBot: func(_ string, _ func(context.Context, *models.Update), _ *http.Client) (telegramBot, *models.User, func(context.Context), error) {
			if attempts.Add(1) == 1 {
				return nil, nil, nil, errors.New("dial failed")
			}
			return stubBot, me, func(ctx context.Context) { <-ctx.Done() }, nil
		},
		newBackoffTimer: immediateTimer,
	}
	p.SetLifecycleHandler(testLifecycleHandler{
		onReady: func(core.Platform) {
			readyCh <- struct{}{}
		},
	})

	if err := p.Start(func(core.Platform, *core.Message) {}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		if err := p.Stop(); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	}()

	select {
	case <-readyCh:
	case <-time.After(time.Second):
		t.Fatal("ready callback not observed")
	}

	if got := attempts.Load(); got < 2 {
		t.Fatalf("attempts = %d, want >= 2", got)
	}
}

func TestPlatformStart_InitialConnectFailureEmitsUnavailableOnceBeforeReady(t *testing.T) {
	var attempts atomic.Int32
	var unavailableCount atomic.Int32
	readyCh := make(chan struct{}, 1)
	stubBot := newStubTelegramBot()
	me := &models.User{ID: 42, Username: "mybot"}

	p := &Platform{
		token:      "token",
		httpClient: &http.Client{},
		newBot: func(_ string, _ func(context.Context, *models.Update), _ *http.Client) (telegramBot, *models.User, func(context.Context), error) {
			if attempts.Add(1) <= 2 {
				return nil, nil, nil, errors.New("dial failed")
			}
			return stubBot, me, func(ctx context.Context) { <-ctx.Done() }, nil
		},
		newBackoffTimer: immediateTimer,
	}
	p.SetLifecycleHandler(testLifecycleHandler{
		onReady: func(core.Platform) {
			readyCh <- struct{}{}
		},
		onUnavailable: func(core.Platform, error) {
			unavailableCount.Add(1)
		},
	})

	if err := p.Start(func(core.Platform, *core.Message) {}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		if err := p.Stop(); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	}()

	select {
	case <-readyCh:
	case <-time.After(time.Second):
		t.Fatal("ready callback not observed")
	}

	if got := unavailableCount.Load(); got != 1 {
		t.Fatalf("unavailable callbacks = %d, want 1", got)
	}
}

func TestPlatformDisconnectedSendPathsReturnNotConnected(t *testing.T) {
	p := &Platform{token: "token", httpClient: &http.Client{}}
	ctx := context.Background()
	rctx := replyContext{chatID: 1, threadID: 0, messageID: 2}

	tests := []struct {
		name string
		run  func() error
	}{
		{name: "Reply", run: func() error { return p.Reply(ctx, rctx, "hello") }},
		{name: "Send", run: func() error { return p.Send(ctx, rctx, "hello") }},
		{name: "SendImage", run: func() error { return p.SendImage(ctx, rctx, core.ImageAttachment{Data: []byte("img")}) }},
		{name: "SendFile", run: func() error { return p.SendFile(ctx, rctx, core.FileAttachment{Data: []byte("file")}) }},
		{name: "SendWithButtons", run: func() error {
			return p.SendWithButtons(ctx, rctx, "hello", [][]core.ButtonOption{{{Text: "A", Data: "a"}}})
		}},
		{name: "SendPreviewStart", run: func() error {
			_, err := p.SendPreviewStart(ctx, rctx, "preview")
			return err
		}},
		{name: "UpdateMessage", run: func() error {
			return p.UpdateMessage(ctx, &telegramPreviewHandle{chatID: 1, messageID: 2}, "preview")
		}},
		{name: "DeletePreviewMessage", run: func() error {
			return p.DeletePreviewMessage(ctx, &telegramPreviewHandle{chatID: 1, messageID: 2})
		}},
		{name: "RegisterCommands", run: func() error {
			return p.RegisterCommands([]core.BotCommandInfo{{Command: "help", Description: "help"}})
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.run()
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(err.Error(), "not connected") {
				t.Fatalf("error = %q, want to contain %q", err.Error(), "not connected")
			}
		})
	}

	stop := p.StartTyping(ctx, rctx)
	stop()
}

func TestPlatformLateReadyIgnoredAfterStop(t *testing.T) {
	connectStarted := make(chan struct{})
	releaseConnect := make(chan struct{})
	connectDone := make(chan struct{})
	readyCh := make(chan struct{}, 1)
	unavailableCh := make(chan error, 1)
	stubBot := newStubTelegramBot()
	me := &models.User{ID: 42, Username: "latebot"}

	p := &Platform{
		token:      "token",
		httpClient: &http.Client{},
		newBot: func(_ string, _ func(context.Context, *models.Update), _ *http.Client) (telegramBot, *models.User, func(context.Context), error) {
			close(connectStarted)
			defer close(connectDone)
			<-releaseConnect
			return stubBot, me, func(ctx context.Context) { <-ctx.Done() }, nil
		},
		newBackoffTimer: immediateTimer,
	}
	p.SetLifecycleHandler(testLifecycleHandler{
		onReady: func(core.Platform) {
			readyCh <- struct{}{}
		},
		onUnavailable: func(_ core.Platform, err error) {
			unavailableCh <- err
		},
	})

	if err := p.Start(func(core.Platform, *core.Message) {}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	<-connectStarted
	if err := p.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	close(releaseConnect)
	<-connectDone

	select {
	case <-readyCh:
		t.Fatal("unexpected ready callback after Stop")
	case err := <-unavailableCh:
		t.Fatalf("unexpected unavailable callback after Stop: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestPlatformStartTypingSwitchesToCurrentBotAfterReconnect(t *testing.T) {
	oldBot := newStubTelegramBot()
	newBot := newStubTelegramBot()
	ticker := newStubTypingTicker()

	p := &Platform{
		token:      "token",
		httpClient: &http.Client{},
		newTypingTicker: func(time.Duration) typingTicker {
			return ticker
		},
	}

	me := &models.User{ID: 42, Username: "old"}
	p.publishBot(oldBot, me)

	ctx, cancel := context.WithCancel(context.Background())
	stop := p.StartTyping(ctx, replyContext{chatID: 1, threadID: 0, messageID: 2})
	defer func() {
		stop()
		cancel()
	}()

	if got := oldBot.SendChatActionCallCount(); got != 1 {
		t.Fatalf("old bot action calls after initial typing = %d, want 1", got)
	}

	me2 := &models.User{ID: 42, Username: "new"}
	p.publishBot(newBot, me2)

	ticker.ch <- time.Now()
	time.Sleep(20 * time.Millisecond)

	if got := oldBot.SendChatActionCallCount(); got != 1 {
		t.Fatalf("old bot action calls after reconnect tick = %d, want 1", got)
	}
	if got := newBot.SendChatActionCallCount(); got != 1 {
		t.Fatalf("new bot action calls after reconnect tick = %d, want 1", got)
	}
}

func TestRetryLogMessage_DistinguishesFailureModes(t *testing.T) {
	tests := []struct {
		name  string
		cause retryCause
		want  string
	}{
		{name: "initial connect failure", cause: retryCauseInitialConnectFailure, want: "telegram: initial connection failed, retrying"},
		{name: "reconnect failure", cause: retryCauseReconnectFailure, want: "telegram: reconnect failed, retrying"},
		{name: "connection lost", cause: retryCauseConnectionLost, want: "telegram: connection lost, retrying"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := retryLogMessage(tt.cause); got != tt.want {
				t.Fatalf("retryLogMessage(%v) = %q, want %q", tt.cause, got, tt.want)
			}
		})
	}
}

func TestExtractEntityText(t *testing.T) {
	tests := []struct {
		name   string
		text   string
		offset int
		length int
		want   string
	}{
		{
			name:   "ASCII only",
			text:   "hello @bot world",
			offset: 6,
			length: 4,
			want:   "@bot",
		},
		{
			name:   "Chinese before mention",
			text:   "你好 @mybot 你好",
			offset: 3,
			length: 6,
			want:   "@mybot",
		},
		{
			// 👍 is U+1F44D = surrogate pair (2 UTF-16 code units)
			// "Hi " = 3, "👍" = 2, " " = 1 → @mybot starts at UTF-16 offset 6
			name:   "emoji before mention (surrogate pair)",
			text:   "Hi 👍 @mybot test",
			offset: 6,
			length: 6,
			want:   "@mybot",
		},
		{
			name:   "multiple emoji before mention",
			text:   "🎉🎊 @testbot",
			offset: 5,
			length: 8,
			want:   "@testbot",
		},
		{
			name:   "out of range returns empty",
			text:   "short",
			offset: 10,
			length: 5,
			want:   "",
		},
		{
			name:   "negative offset returns empty",
			text:   "hello",
			offset: -1,
			length: 3,
			want:   "",
		},
		{
			name:   "negative length returns empty",
			text:   "hello",
			offset: 0,
			length: -1,
			want:   "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := extractEntityText(tt.text, tt.offset, tt.length)
			if got != tt.want {
				t.Errorf("extractEntityText(%q, %d, %d) = %q, want %q",
					tt.text, tt.offset, tt.length, got, tt.want)
			}
		})
	}
}

func TestSendAudioRejectsInvalidReplyContext(t *testing.T) {
	p := &Platform{}

	err := p.SendAudio(context.Background(), "bad-context", []byte("data"), "mp3")
	if err == nil {
		t.Fatal("expected error for invalid reply context")
	}
	if !strings.Contains(err.Error(), "telegram: SendAudio: invalid reply context type") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSendAudioReturnsConversionErrorForWAV(t *testing.T) {
	orig := telegramConvertAudioToOpus
	t.Cleanup(func() { telegramConvertAudioToOpus = orig })

	telegramConvertAudioToOpus = func(_ context.Context, _ []byte, _ string) ([]byte, error) {
		return nil, errors.New("mock conversion failure")
	}

	stubBot := newStubTelegramBot()
	p := &Platform{}
	p.bot = stubBot
	p.selfUser = &models.User{ID: 1, Username: "testbot"}

	err := p.SendAudio(context.Background(), replyContext{chatID: 123}, []byte("wav-data"), "wav")
	if err == nil {
		t.Fatal("expected conversion error")
	}
	if !strings.Contains(err.Error(), "telegram: SendAudio: convert wav to opus") {
		t.Fatalf("unexpected error prefix: %v", err)
	}
	if !strings.Contains(err.Error(), "mock conversion failure") {
		t.Fatalf("expected wrapped conversion error, got: %v", err)
	}
}

func TestTruncateTelegramBotDescription_UTF8Safe(t *testing.T) {
	t.Parallel()
	cjk := strings.Repeat("你", 200)
	out := truncateTelegramBotDescription(cjk)
	if !utf8.ValidString(out) {
		t.Fatal("invalid UTF-8 from CJK description")
	}
	if got, max := utf8.RuneCountInString(out), telegramBotCommandDescriptionLimit; got > max {
		t.Fatalf("rune count %d > %d", got, max)
	}

	long := strings.Repeat("b", 60)
	out2 := truncateTelegramBotDescription(long)
	if want := telegramBotCommandDescriptionLimit; utf8.RuneCountInString(out2) != want {
		t.Fatalf("ascii truncation: got %d runes want %d", utf8.RuneCountInString(out2), want)
	}
	if !utf8.ValidString(out2) {
		t.Fatal("invalid UTF-8 after ascii truncation")
	}
}

func TestTruncateForLog_UTF8Safe(t *testing.T) {
	t.Parallel()
	s := strings.Repeat("世", 50) // 50 runes
	out := truncateForLog(s, 10)
	if !utf8.ValidString(out) {
		t.Fatal("invalid UTF-8")
	}
	if utf8.RuneCountInString(out) != 13 { // 10 + "..."
		t.Fatalf("got %d runes", utf8.RuneCountInString(out))
	}
}

func TestSendAudioMP3PrefersVoice(t *testing.T) {
	var paths []string
	p := newTelegramTestPlatform(t, func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		fmt.Fprint(w, `{"ok":true,"result":{"message_id":1}}`)
	})

	if err := p.SendAudio(context.Background(), replyContext{chatID: 123}, []byte("mp3-data"), "mp3"); err != nil {
		t.Fatalf("SendAudio returned error: %v", err)
	}

	if len(paths) != 1 {
		t.Fatalf("request count = %d, want 1", len(paths))
	}
	if !strings.HasSuffix(paths[0], "/sendVoice") {
		t.Fatalf("path = %q, want sendVoice", paths[0])
	}
}

func TestSendAudioWAVConvertsToVoice(t *testing.T) {
	orig := telegramConvertAudioToOpus
	t.Cleanup(func() { telegramConvertAudioToOpus = orig })

	var (
		paths      []string
		converted  bool
		gotFormat  string
		gotPayload []byte
	)
	telegramConvertAudioToOpus = func(_ context.Context, audio []byte, format string) ([]byte, error) {
		converted = true
		gotFormat = format
		gotPayload = append([]byte(nil), audio...)
		return []byte("converted-opus"), nil
	}

	p := newTelegramTestPlatform(t, func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		fmt.Fprint(w, `{"ok":true,"result":{"message_id":1}}`)
	})

	if err := p.SendAudio(context.Background(), replyContext{chatID: 123}, []byte("wav-data"), "wav"); err != nil {
		t.Fatalf("SendAudio returned error: %v", err)
	}

	if !converted {
		t.Fatal("expected wav input to be converted before sendVoice")
	}
	if gotFormat != "wav" {
		t.Fatalf("converter format = %q, want wav", gotFormat)
	}
	if string(gotPayload) != "wav-data" {
		t.Fatalf("converter payload = %q, want wav-data", gotPayload)
	}
	if len(paths) != 1 || !strings.HasSuffix(paths[0], "/sendVoice") {
		t.Fatalf("paths = %v, want only sendVoice", paths)
	}
}

func TestSendAudioFallsBackToSendAudioForMP3(t *testing.T) {
	var paths []string
	p := newTelegramTestPlatform(t, func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		if strings.HasSuffix(r.URL.Path, "/sendVoice") {
			fmt.Fprint(w, `{"ok":false,"error_code":400,"description":"voice rejected"}`)
			return
		}
		fmt.Fprint(w, `{"ok":true,"result":{"message_id":1}}`)
	})

	if err := p.SendAudio(context.Background(), replyContext{chatID: 123}, []byte("mp3-data"), "mp3"); err != nil {
		t.Fatalf("SendAudio returned error: %v", err)
	}

	if len(paths) != 2 {
		t.Fatalf("request count = %d, want 2", len(paths))
	}
	if !strings.HasSuffix(paths[0], "/sendVoice") || !strings.HasSuffix(paths[1], "/sendAudio") {
		t.Fatalf("paths = %v, want sendVoice then sendAudio", paths)
	}
}

func TestBuildSessionKey(t *testing.T) {
	tests := []struct {
		name   string
		shared bool
		chatID int64
		thread int
		userID int64
		want   string
	}{
		{name: "private no topic", shared: false, chatID: 100, thread: 0, userID: 7, want: "telegram:100:7"},
		{name: "private with topic", shared: false, chatID: 100, thread: 42, userID: 7, want: "telegram:100:42:7"},
		{name: "shared no topic", shared: true, chatID: 100, thread: 0, userID: 7, want: "telegram:100"},
		{name: "shared with topic", shared: true, chatID: 100, thread: 42, userID: 7, want: "telegram:100:42"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &Platform{shareSessionInChannel: tt.shared}
			got := p.buildSessionKey(tt.chatID, tt.thread, tt.userID)
			if got != tt.want {
				t.Fatalf("buildSessionKey(%d, %d, %d) = %q, want %q", tt.chatID, tt.thread, tt.userID, got, tt.want)
			}
		})
	}
}

func TestReconstructReplyCtx(t *testing.T) {
	tests := []struct {
		name     string
		shared   bool
		key      string
		wantChat int64
		wantThr  int
		wantErr  bool
	}{
		{name: "shared no topic", shared: true, key: "telegram:100", wantChat: 100, wantThr: 0},
		{name: "shared with topic", shared: true, key: "telegram:100:42", wantChat: 100, wantThr: 42},
		{name: "per-user no topic", shared: false, key: "telegram:100:7", wantChat: 100, wantThr: 0},
		{name: "per-user with topic", shared: false, key: "telegram:100:42:7", wantChat: 100, wantThr: 42},
		{name: "invalid prefix", shared: false, key: "slack:100:7", wantErr: true},
		{name: "too short", shared: false, key: "telegram", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &Platform{shareSessionInChannel: tt.shared}
			rctx, err := p.ReconstructReplyCtx(tt.key)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			rc := rctx.(replyContext)
			if rc.chatID != tt.wantChat {
				t.Fatalf("chatID = %d, want %d", rc.chatID, tt.wantChat)
			}
			if rc.threadID != tt.wantThr {
				t.Fatalf("threadID = %d, want %d", rc.threadID, tt.wantThr)
			}
		})
	}
}

func TestIsDirectedAtBot(t *testing.T) {
	p := &Platform{token: "token", httpClient: &http.Client{}}
	p.selfUser = &models.User{ID: 42, Username: "mybot"}

	tests := []struct {
		name string
		msg  *models.Message
		want bool
	}{
		{
			name: "command without @suffix",
			msg: &models.Message{
				Text: "/help",
				Chat: models.Chat{ID: 1, Type: models.ChatTypeGroup},
				Entities: []models.MessageEntity{
					{Type: models.MessageEntityTypeBotCommand, Offset: 0, Length: 5},
				},
			},
			want: true,
		},
		{
			name: "command @mybot",
			msg: &models.Message{
				Text: "/help@mybot",
				Chat: models.Chat{ID: 1, Type: models.ChatTypeGroup},
				Entities: []models.MessageEntity{
					{Type: models.MessageEntityTypeBotCommand, Offset: 0, Length: 11},
				},
			},
			want: true,
		},
		{
			name: "command @otherbot",
			msg: &models.Message{
				Text: "/help@otherbot",
				Chat: models.Chat{ID: 1, Type: models.ChatTypeGroup},
				Entities: []models.MessageEntity{
					{Type: models.MessageEntityTypeBotCommand, Offset: 0, Length: 14},
				},
			},
			want: false,
		},
		{
			name: "@mention in text",
			msg: &models.Message{
				Text: "hey @mybot do something",
				Chat: models.Chat{ID: 1, Type: models.ChatTypeGroup},
				Entities: []models.MessageEntity{
					{Type: models.MessageEntityTypeMention, Offset: 4, Length: 6},
				},
			},
			want: true,
		},
		{
			name: "reply to bot message",
			msg: &models.Message{
				Text: "yes do it",
				Chat: models.Chat{ID: 1, Type: models.ChatTypeGroup},
				ReplyToMessage: &models.Message{
					From: &models.User{ID: 42},
				},
			},
			want: true,
		},
		{
			name: "plain text not directed",
			msg: &models.Message{
				Text: "hello everyone",
				Chat: models.Chat{ID: 1, Type: models.ChatTypeGroup},
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := p.isDirectedAtBot(tt.msg)
			if got != tt.want {
				t.Fatalf("isDirectedAtBot() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBotToBotExplicitTargetRejectsReplyOnly(t *testing.T) {
	p := &Platform{selfUser: &models.User{ID: 42, Username: "mybot"}}
	msg := &models.Message{
		Text:           "continuing because this is a reply",
		From:           &models.User{ID: 7, IsBot: true},
		ReplyToMessage: &models.Message{From: &models.User{ID: 42, IsBot: true}},
	}
	if p.isExplicitlyDirectedAtBot(msg) {
		t.Fatal("reply-only bot message must not count as an explicit target")
	}
}

func TestBotToBotExplicitTargetAcceptsMentionAndTargetedCommand(t *testing.T) {
	p := &Platform{selfUser: &models.User{ID: 42, Username: "mybot"}}
	mention := &models.Message{
		Text:     "please ask @mybot",
		Entities: []models.MessageEntity{{Type: models.MessageEntityTypeMention, Offset: 11, Length: 6}},
	}
	if !p.isExplicitlyDirectedAtBot(mention) {
		t.Fatal("explicit @mention should be accepted")
	}
	targetedCommand := &models.Message{
		Text:     "/ask@mybot hello",
		Entities: []models.MessageEntity{{Type: models.MessageEntityTypeBotCommand, Offset: 0, Length: 10}},
	}
	if !p.isExplicitlyDirectedAtBot(targetedCommand) {
		t.Fatal("targeted command should be accepted")
	}
	plainCommand := &models.Message{
		Text:     "/ask hello",
		Entities: []models.MessageEntity{{Type: models.MessageEntityTypeBotCommand, Offset: 0, Length: 4}},
	}
	if p.isExplicitlyDirectedAtBot(plainCommand) {
		t.Fatal("plain command from another bot must not be accepted")
	}
}

func TestBotLoopBreakerAndHumanReset(t *testing.T) {
	p := &Platform{
		botMaxConsecutive: 3,
		botMinInterval:    2 * time.Second,
		botConsecutive:    make(map[int64]int),
		botMuted:          make(map[int64]bool),
		botLastAccepted:   make(map[string]time.Time),
	}
	base := time.Unix(100, 0)
	if !p.acceptBotMessage(10, 20, base) {
		t.Fatal("first bot message should be accepted")
	}
	if p.acceptBotMessage(10, 20, base.Add(time.Second)) {
		t.Fatal("too-fast bot message should be rate limited")
	}
	if !p.acceptBotMessage(10, 20, base.Add(2*time.Second)) || !p.acceptBotMessage(10, 20, base.Add(4*time.Second)) {
		t.Fatal("messages through the configured consecutive limit should be accepted")
	}
	if p.acceptBotMessage(10, 20, base.Add(6*time.Second)) {
		t.Fatal("message beyond the consecutive limit should trip the breaker")
	}
	p.resetBotSafety(10)
	if !p.acceptBotMessage(10, 20, base.Add(7*time.Second)) {
		t.Fatal("human reset should reopen bot routing immediately")
	}
}

func TestHandleMessageWithForumTopic(t *testing.T) {
	handled := make(chan *core.Message, 1)
	p := &Platform{
		token:         "token",
		httpClient:    &http.Client{},
		groupReplyAll: true,
	}
	p.handler = func(_ core.Platform, msg *core.Message) {
		handled <- msg
	}
	stubBot := newStubTelegramBot()
	p.bot = stubBot
	p.selfUser = &models.User{ID: 42, Username: "mybot"}

	msg := &models.Message{
		ID:              10,
		MessageThreadID: 55,
		Text:            "hello from topic",
		Date:            int(time.Now().Unix()),
		From:            &models.User{ID: 7, Username: "alice"},
		Chat: models.Chat{
			ID:      100,
			Type:    models.ChatTypeSupergroup,
			Title:   "Test Group",
			IsForum: true,
		},
	}

	p.handleMessage(context.Background(), msg)

	select {
	case got := <-handled:
		if got.SessionKey != "telegram:100:55:7" {
			t.Fatalf("SessionKey = %q, want %q", got.SessionKey, "telegram:100:55:7")
		}
		rc := got.ReplyCtx.(replyContext)
		if rc.threadID != 55 {
			t.Fatalf("threadID = %d, want 55", rc.threadID)
		}
	case <-time.After(time.Second):
		t.Fatal("message not handled")
	}
}

func TestHandleMessagePrivateTopicUsesThreadID(t *testing.T) {
	handled := make(chan *core.Message, 1)
	p := &Platform{
		token:         "token",
		httpClient:    &http.Client{},
		groupReplyAll: true,
	}
	p.handler = func(_ core.Platform, msg *core.Message) {
		handled <- msg
	}
	stubBot := newStubTelegramBot()
	p.bot = stubBot
	p.selfUser = &models.User{ID: 42, Username: "mybot"}

	msg := &models.Message{
		ID:              10,
		MessageThreadID: 55,
		Text:            "hello",
		Date:            int(time.Now().Unix()),
		From:            &models.User{ID: 7, Username: "alice"},
		Chat: models.Chat{
			ID:      100,
			Type:    models.ChatTypePrivate,
			IsForum: false,
		},
	}

	p.handleMessage(context.Background(), msg)

	select {
	case got := <-handled:
		if got.SessionKey != "telegram:100:55:7" {
			t.Fatalf("SessionKey = %q, want %q", got.SessionKey, "telegram:100:55:7")
		}
		rc := got.ReplyCtx.(replyContext)
		if rc.threadID != 55 {
			t.Fatalf("threadID = %d, want 55", rc.threadID)
		}
	case <-time.After(time.Second):
		t.Fatal("message not handled")
	}
}

func newTelegramTestPlatform(t *testing.T, handler func(http.ResponseWriter, *http.Request)) *Platform {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/getMe") {
			fmt.Fprint(w, `{"ok":true,"result":{"id":1,"is_bot":true,"first_name":"Test","username":"testbot"}}`)
			return
		}
		handler(w, r)
	}))
	t.Cleanup(server.Close)

	b, err := tgbot.New("TEST_TOKEN",
		tgbot.WithServerURL(server.URL),
		tgbot.WithHTTPClient(5*time.Second, server.Client()),
	)
	if err != nil {
		t.Fatalf("tgbot.New returned error: %v", err)
	}

	return &Platform{
		bot:        b,
		selfUser:   &models.User{ID: 1, Username: "testbot"},
		httpClient: server.Client(),
	}
}

func TestNewProgressStyleDefault(t *testing.T) {
	p, err := New(map[string]any{"token": "test-token"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	tg, ok := p.(*Platform)
	if !ok {
		t.Fatalf("expected *Platform, got %T", p)
	}
	if got := tg.ProgressStyle(); got != "compact" {
		t.Fatalf("default ProgressStyle() = %q, want %q", got, "compact")
	}
}

func TestNewProgressStyleOptions(t *testing.T) {
	tests := []struct {
		name     string
		input    any
		wantErr  bool
		wantMode string
	}{
		{name: "explicit compact", input: "compact", wantMode: "compact"},
		{name: "explicit legacy", input: "legacy", wantMode: "legacy"},
		{name: "card normalized to compact", input: "card", wantMode: "compact"},
		{name: "uppercase tolerated", input: "COMPACT", wantMode: "compact"},
		{name: "whitespace tolerated", input: "  legacy  ", wantMode: "legacy"},
		{name: "empty string keeps default", input: "", wantMode: "compact"},
		{name: "invalid value rejected", input: "fancy", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(map[string]any{
				"token":          "test-token",
				"progress_style": tc.input,
			})
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for input %v, got nil", tc.input)
				}
				if !strings.Contains(err.Error(), "invalid progress_style") {
					t.Fatalf("error = %q, want substring 'invalid progress_style'", err.Error())
				}
				return
			}
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			tg := p.(*Platform)
			if got := tg.ProgressStyle(); got != tc.wantMode {
				t.Fatalf("ProgressStyle() = %q, want %q", got, tc.wantMode)
			}
		})
	}
}

// TestProgressStyleProviderInterface verifies *Platform satisfies the
// core.ProgressStyleProvider interface so the engine's
// progressStyleForPlatform() picks up our implementation rather than
// falling back to legacy.
func TestProgressStyleProviderInterface(t *testing.T) {
	var p core.Platform = &Platform{progressStyle: "compact"}
	provider, ok := p.(interface{ ProgressStyle() string })
	if !ok {
		t.Fatalf("*Platform does not satisfy ProgressStyle() interface")
	}
	if got := provider.ProgressStyle(); got != "compact" {
		t.Fatalf("ProgressStyle() = %q, want compact", got)
	}
}

func TestSplitBubbles(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  []string
	}{
		{name: "no blank line stays single", input: "one\ntwo", want: []string{"one\ntwo"}},
		{name: "blank line splits", input: "one\n\ntwo", want: []string{"one", "two"}},
		{name: "multiple blank lines collapse", input: "one\n\n\n\ntwo", want: []string{"one", "two"}},
		{name: "whitespace-only line counts as blank", input: "one\n  \ntwo", want: []string{"one", "two"}},
		{name: "CRLF tolerated", input: "one\r\n\r\ntwo", want: []string{"one", "two"}},
		{name: "leading and trailing blanks dropped", input: "\n\none\n\ntwo\n\n", want: []string{"one", "two"}},
		{name: "segments are trimmed", input: "  one  \n\n  two  ", want: []string{"one", "two"}},
		{name: "all blank yields none", input: "\n\n \n\n", want: nil},
		{name: "empty yields none", input: "", want: nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := splitBubbles(tc.input)
			if len(got) != len(tc.want) {
				t.Fatalf("splitBubbles(%q) = %v, want %v", tc.input, got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("splitBubbles(%q)[%d] = %q, want %q", tc.input, i, got[i], tc.want[i])
				}
			}
		})
	}
}

// newConnectedBubblePlatform returns a Platform with the stub bot published,
// so Reply/Send reach the bot directly.
func newConnectedBubblePlatform(split bool, bot *stubTelegramBot) *Platform {
	p := &Platform{token: "token", httpClient: &http.Client{}, splitOnBlankLines: split}
	p.publishBot(bot, &models.User{ID: 1, Username: "testbot"})
	return p
}

func TestReplySplitsOnBlankLines(t *testing.T) {
	bot := newStubTelegramBot()
	p := newConnectedBubblePlatform(true, bot)

	err := p.Reply(context.Background(), replyContext{chatID: 1, messageID: 42}, "one\n\ntwo\n\nthree")
	if err != nil {
		t.Fatalf("Reply: %v", err)
	}
	params := bot.SentMessageParams()
	if len(params) != 3 {
		t.Fatalf("SendMessage calls = %d, want 3", len(params))
	}
	wantTexts := []string{"one", "two", "three"}
	for i, want := range wantTexts {
		if params[i].Text != want {
			t.Fatalf("bubble %d text = %q, want %q", i, params[i].Text, want)
		}
	}
	// Only the first bubble threads as a reply to the triggering message.
	if params[0].ReplyParameters == nil || params[0].ReplyParameters.MessageID != 42 {
		t.Fatalf("first bubble ReplyParameters = %+v, want reply to message 42", params[0].ReplyParameters)
	}
	for i := 1; i < len(params); i++ {
		if params[i].ReplyParameters != nil {
			t.Fatalf("bubble %d unexpectedly carries ReplyParameters %+v", i, params[i].ReplyParameters)
		}
	}
}

func TestSendSplitsOnBlankLines(t *testing.T) {
	bot := newStubTelegramBot()
	p := newConnectedBubblePlatform(true, bot)

	err := p.Send(context.Background(), replyContext{chatID: 1, messageID: 42}, "one\n\ntwo")
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	params := bot.SentMessageParams()
	if len(params) != 2 {
		t.Fatalf("SendMessage calls = %d, want 2", len(params))
	}
	for i, want := range []string{"one", "two"} {
		if params[i].Text != want {
			t.Fatalf("bubble %d text = %q, want %q", i, params[i].Text, want)
		}
		if params[i].ReplyParameters != nil {
			t.Fatalf("Send bubble %d unexpectedly carries ReplyParameters %+v", i, params[i].ReplyParameters)
		}
	}
}

func TestReplySplitDisabledSendsSingleMessage(t *testing.T) {
	bot := newStubTelegramBot()
	p := newConnectedBubblePlatform(false, bot)

	err := p.Reply(context.Background(), replyContext{chatID: 1, messageID: 42}, "one\n\ntwo")
	if err != nil {
		t.Fatalf("Reply: %v", err)
	}
	params := bot.SentMessageParams()
	if len(params) != 1 {
		t.Fatalf("SendMessage calls = %d, want 1 (split disabled)", len(params))
	}
	if params[0].Text != "one\n\ntwo" {
		t.Fatalf("text = %q, want unsplit content", params[0].Text)
	}
}

func TestReplySingleBubbleKeepsExactPath(t *testing.T) {
	bot := newStubTelegramBot()
	p := newConnectedBubblePlatform(true, bot)

	// Content without blank lines must behave exactly as before the option
	// existed: one message, threaded as a reply.
	err := p.Reply(context.Background(), replyContext{chatID: 1, messageID: 42}, "just one paragraph")
	if err != nil {
		t.Fatalf("Reply: %v", err)
	}
	params := bot.SentMessageParams()
	if len(params) != 1 {
		t.Fatalf("SendMessage calls = %d, want 1", len(params))
	}
	if params[0].Text != "just one paragraph" {
		t.Fatalf("text = %q, want %q", params[0].Text, "just one paragraph")
	}
	if params[0].ReplyParameters == nil || params[0].ReplyParameters.MessageID != 42 {
		t.Fatalf("ReplyParameters = %+v, want reply to message 42", params[0].ReplyParameters)
	}
}

// botTextMessage builds a group text message from a whitelisted peer bot.
// mention, when non-empty, is attached as a mention entity at offset 0.
func botTextMessage(chatID, senderID int64, id int, text, mention string) *models.Message {
	msg := &models.Message{
		ID:   id,
		Text: text,
		Date: int(time.Now().Unix()),
		From: &models.User{ID: senderID, IsBot: true, Username: "peerbot"},
		Chat: models.Chat{ID: chatID, Type: models.ChatTypeSupergroup, Title: "Test Group"},
	}
	if mention != "" {
		msg.Entities = []models.MessageEntity{{Type: models.MessageEntityTypeMention, Offset: 0, Length: len(mention)}}
	}
	return msg
}

// newBurstTestPlatform returns a Platform wired for bot-burst tests: peer bot
// 7 is whitelisted, humans use ID 99, and the handler records dispatches.
func newBurstTestPlatform(window time.Duration, maxConsecutive int) (*Platform, func() []*core.Message) {
	var mu sync.Mutex
	var got []*core.Message
	p := &Platform{
		token:                 "token",
		httpClient:            &http.Client{},
		allowFrom:             "99",
		botAllowFrom:          "7",
		botExplicitTargetOnly: true,
		botMaxConsecutive:     maxConsecutive,
		botBurstWindow:        window,
		botConsecutive:        make(map[int64]int),
		botMuted:              make(map[int64]bool),
		botLastAccepted:       make(map[string]time.Time),
		botBursts:             make(map[string]*botBurst),
	}
	p.selfUser = &models.User{ID: 42, Username: "mybot"}
	p.handler = func(_ core.Platform, msg *core.Message) {
		mu.Lock()
		got = append(got, msg)
		mu.Unlock()
	}
	return p, func() []*core.Message {
		mu.Lock()
		defer mu.Unlock()
		out := make([]*core.Message, len(got))
		copy(out, got)
		return out
	}
}

func TestBotBurstAggregatesBubbles(t *testing.T) {
	p, got := newBurstTestPlatform(60*time.Millisecond, 3)

	p.handleMessage(context.Background(), botTextMessage(100, 7, 1, "@mybot first", "@mybot"))
	p.handleMessage(context.Background(), botTextMessage(100, 7, 2, "second", ""))
	p.handleMessage(context.Background(), botTextMessage(100, 7, 3, "third", ""))

	time.Sleep(200 * time.Millisecond)
	msgs := got()
	if len(msgs) != 1 {
		t.Fatalf("dispatches = %d, want 1 aggregated burst", len(msgs))
	}
	if want := "first\n\nsecond\n\nthird"; msgs[0].Content != want {
		t.Fatalf("Content = %q, want %q", msgs[0].Content, want)
	}
	if msgs[0].SessionKey != "telegram:100:7" {
		t.Fatalf("SessionKey = %q, want %q", msgs[0].SessionKey, "telegram:100:7")
	}
}

func TestBotBurstDropsUndirectedWithoutBurst(t *testing.T) {
	p, got := newBurstTestPlatform(60*time.Millisecond, 3)

	p.handleMessage(context.Background(), botTextMessage(100, 7, 1, "just a stray bubble", ""))

	time.Sleep(200 * time.Millisecond)
	if msgs := got(); len(msgs) != 0 {
		t.Fatalf("dispatches = %d, want 0 (undirected bot message dropped)", len(msgs))
	}
}

func TestBotBurstWindowZeroRestoresPerMessageGating(t *testing.T) {
	p, got := newBurstTestPlatform(0, 3)

	p.handleMessage(context.Background(), botTextMessage(100, 7, 1, "@mybot first", "@mybot"))
	p.handleMessage(context.Background(), botTextMessage(100, 7, 2, "second", ""))

	time.Sleep(100 * time.Millisecond)
	msgs := got()
	if len(msgs) != 1 {
		t.Fatalf("dispatches = %d, want 1 (only the directed message)", len(msgs))
	}
	if msgs[0].Content != "first" {
		t.Fatalf("Content = %q, want %q (no aggregation when disabled)", msgs[0].Content, "first")
	}
}

func TestBotBurstCountsOneTurnForBreaker(t *testing.T) {
	p, got := newBurstTestPlatform(50*time.Millisecond, 1)

	// Burst 1: three bubbles, one directed — costs exactly one turn.
	p.handleMessage(context.Background(), botTextMessage(100, 7, 1, "@mybot one", "@mybot"))
	p.handleMessage(context.Background(), botTextMessage(100, 7, 2, "two", ""))
	p.handleMessage(context.Background(), botTextMessage(100, 7, 3, "three", ""))
	time.Sleep(150 * time.Millisecond)

	// Burst 2 exceeds the consecutive limit (1) and is muted.
	p.handleMessage(context.Background(), botTextMessage(100, 7, 4, "@mybot again", "@mybot"))
	time.Sleep(150 * time.Millisecond)

	// Burst 3 while muted is dropped too.
	p.handleMessage(context.Background(), botTextMessage(100, 7, 5, "@mybot still here", "@mybot"))
	time.Sleep(150 * time.Millisecond)

	if msgs := got(); len(msgs) != 1 {
		t.Fatalf("dispatches before human reset = %d, want 1", len(msgs))
	}

	// A human message resets the breaker.
	human := &models.Message{
		ID:   6,
		Text: "hi",
		Date: int(time.Now().Unix()),
		From: &models.User{ID: 99, Username: "alice"},
		Chat: models.Chat{ID: 100, Type: models.ChatTypeSupergroup, Title: "Test Group"},
	}
	p.handleMessage(context.Background(), human)

	p.handleMessage(context.Background(), botTextMessage(100, 7, 7, "@mybot back", "@mybot"))
	time.Sleep(150 * time.Millisecond)

	msgs := got()
	if len(msgs) != 2 {
		t.Fatalf("dispatches after human reset = %d, want 2", len(msgs))
	}
	if msgs[1].Content != "back" {
		t.Fatalf("second burst Content = %q, want %q", msgs[1].Content, "back")
	}
}

func TestBotBurstIsolatesForumTopics(t *testing.T) {
	p, got := newBurstTestPlatform(50*time.Millisecond, 3)
	first := botTextMessage(100, 7, 1, "@mybot topic one", "@mybot")
	first.Chat.IsForum = true
	first.MessageThreadID = 11
	second := botTextMessage(100, 7, 2, "@mybot topic two", "@mybot")
	second.Chat.IsForum = true
	second.MessageThreadID = 22

	p.handleMessage(context.Background(), first)
	p.handleMessage(context.Background(), second)
	time.Sleep(150 * time.Millisecond)

	msgs := got()
	if len(msgs) != 2 {
		t.Fatalf("dispatches = %d, want 2 topic-isolated bursts", len(msgs))
	}
	keys := map[string]bool{msgs[0].SessionKey: true, msgs[1].SessionKey: true}
	if !keys["telegram:100:11:7"] || !keys["telegram:100:22:7"] {
		t.Fatalf("session keys = %v, want separate topic keys", keys)
	}
}

func TestBotBurstSecondDirectedMessageStartsNewTurn(t *testing.T) {
	p, got := newBurstTestPlatform(50*time.Millisecond, 3)
	p.handleMessage(context.Background(), botTextMessage(100, 7, 1, "@mybot first request", "@mybot"))
	p.handleMessage(context.Background(), botTextMessage(100, 7, 2, "@mybot second request", "@mybot"))
	time.Sleep(150 * time.Millisecond)

	msgs := got()
	if len(msgs) != 2 {
		t.Fatalf("dispatches = %d, want 2 logical turns", len(msgs))
	}
	if msgs[0].Content != "first request" || msgs[1].Content != "second request" {
		t.Fatalf("contents = [%q, %q], want two unmerged requests", msgs[0].Content, msgs[1].Content)
	}
}

func TestBotBurstHumanMessageClosesContinuationWindow(t *testing.T) {
	p, got := newBurstTestPlatform(time.Second, 3)
	p.handleMessage(context.Background(), botTextMessage(100, 7, 1, "@mybot authorized", "@mybot"))
	human := &models.Message{
		ID:   2,
		Text: "human boundary",
		Date: int(time.Now().Unix()),
		From: &models.User{ID: 99, Username: "alice"},
		Chat: models.Chat{ID: 100, Type: models.ChatTypeSupergroup, Title: "Test Group"},
	}
	p.handleMessage(context.Background(), human)
	p.handleMessage(context.Background(), botTextMessage(100, 7, 3, "undirected after human", ""))
	time.Sleep(50 * time.Millisecond)

	msgs := got()
	if len(msgs) != 1 || msgs[0].Content != "authorized" {
		t.Fatalf("messages = %+v, want only the burst closed by the human boundary", msgs)
	}
}

func TestBotBurstStaleTimerGenerationCannotFlushNewWindow(t *testing.T) {
	p, got := newBurstTestPlatform(time.Hour, 3)
	p.handleMessage(context.Background(), botTextMessage(100, 7, 1, "@mybot first", "@mybot"))
	key := "100:0:7"
	p.botSafetyMu.Lock()
	oldGeneration := p.botBursts[key].generation
	p.botSafetyMu.Unlock()
	p.handleMessage(context.Background(), botTextMessage(100, 7, 2, "second", ""))

	p.flushBotBurst(key, oldGeneration)
	if msgs := got(); len(msgs) != 0 {
		t.Fatalf("stale timer dispatched %d messages, want 0", len(msgs))
	}
	p.botSafetyMu.Lock()
	currentGeneration := p.botBursts[key].generation
	p.botSafetyMu.Unlock()
	p.flushBotBurst(key, currentGeneration)
	msgs := got()
	if len(msgs) != 1 || msgs[0].Content != "first\n\nsecond" {
		t.Fatalf("messages = %+v, want one complete current burst", msgs)
	}
}

func TestBotBurstCharacterCapCountsRunes(t *testing.T) {
	p, got := newBurstTestPlatform(50*time.Millisecond, 3)
	first := "@mybot " + strings.Repeat("界", 2000)
	second := strings.Repeat("文", 1000)
	p.handleMessage(context.Background(), botTextMessage(100, 7, 1, first, "@mybot"))
	p.handleMessage(context.Background(), botTextMessage(100, 7, 2, second, ""))
	time.Sleep(150 * time.Millisecond)

	msgs := got()
	if len(msgs) != 1 {
		t.Fatalf("dispatches = %d, want 1 Unicode burst", len(msgs))
	}
	if utf8.RuneCountInString(msgs[0].Content) < 3000 {
		t.Fatalf("content runes = %d, want both Unicode bubbles preserved", utf8.RuneCountInString(msgs[0].Content))
	}
}

func TestBotBurstCapClosesImmediately(t *testing.T) {
	p, got := newBurstTestPlatform(time.Hour, 3)
	p.handleMessage(context.Background(), botTextMessage(100, 7, 1, "@mybot first", "@mybot"))
	for i := 2; i <= botBurstMaxMessages; i++ {
		p.handleMessage(context.Background(), botTextMessage(100, 7, i, fmt.Sprintf("part %d", i), ""))
	}
	p.handleMessage(context.Background(), botTextMessage(100, 7, 99, "over cap", ""))

	msgs := got()
	if len(msgs) != 1 {
		t.Fatalf("dispatches = %d, want immediate capped-burst dispatch", len(msgs))
	}
	if strings.Contains(msgs[0].Content, "over cap") {
		t.Fatal("over-cap bubble must not be appended")
	}
}
