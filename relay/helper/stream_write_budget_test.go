package helper

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (r *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	r.deadlines = append(r.deadlines, deadline)
	return nil
}

func TestStreamWriteBudget(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	var budget StreamWriteBudget
	steps := []struct {
		name  string
		at    time.Duration
		bytes int
		want  time.Duration
	}{
		{"small event", 0, 8 << 10, 31 * time.Second},
		{"image event gets the time a slow client needs", 0, 3600 << 10, 481 * time.Second},
		{"next write keeps the image budget", 60 * time.Second, 8 << 10, 482 * time.Second},
		{"budget starts over once it ran out", 600 * time.Second, 8 << 10, 631 * time.Second},
	}
	for _, step := range steps {
		assert.Equal(t, start.Add(step.want), budget.Deadline(start.Add(step.at), step.bytes), step.name)
	}
}

func TestSetEventStreamHeadersBoundsStreamWritesByBudget(t *testing.T) {
	recorder := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
	SetEventStreamHeaders(c)

	before := time.Now()
	require.NoError(t, StringData(c, strings.Repeat("A", 3600<<10)))

	require.NotEmpty(t, recorder.deadlines)
	assert.False(t, recorder.deadlines[0].Before(before.Add(streamWriteTimeout+450*time.Second)))
	assert.Contains(t, recorder.Body.String(), "data: AAAA")
}

// nonUnwrappingResponseWriter 模拟没有 Unwrap 方法的外层 gin.ResponseWriter。
type nonUnwrappingResponseWriter struct {
	gin.ResponseWriter
}

func TestPingBytesWrittenAndEventStreamHeadersSet(t *testing.T) {
	t.Run("未设 SSE 头时不统计心跳字节", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		assert.False(t, EventStreamHeadersSet(c))
		require.NoError(t, PingData(c))
		assert.Equal(t, int64(0), PingBytesWritten(c))
	})

	t.Run("外层包无 Unwrap 的 ResponseWriter 时仍累计心跳字节", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		SetEventStreamHeaders(c)
		assert.True(t, EventStreamHeadersSet(c))

		require.NoError(t, PingData(c))
		assert.Equal(t, int64(len(": PING\n\n")), PingBytesWritten(c))

		// 外层再包一层不实现 Unwrap 的 ResponseWriter，计数不依赖 writer 链。
		c.Writer = &nonUnwrappingResponseWriter{ResponseWriter: c.Writer}
		require.NoError(t, PingData(c))
		assert.Equal(t, int64(2*len(": PING\n\n")), PingBytesWritten(c))
		assert.Equal(t, 2*len(": PING\n\n"), c.Writer.Size())

		// 重复调用 SetEventStreamHeaders 不重置计数。
		SetEventStreamHeaders(c)
		assert.Equal(t, int64(2*len(": PING\n\n")), PingBytesWritten(c))
	})
}
