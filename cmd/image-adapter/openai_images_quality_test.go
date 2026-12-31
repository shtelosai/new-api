package main

import (
	"bytes"
	"mime"
	"mime/multipart"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 改图走表单，画质也要传给上游，否则上游按 auto 自己挑档，网关的画质上限不起作用。
func TestOpenAIImagesEditFormCarriesQuality(t *testing.T) {
	for _, quality := range []string{"medium", ""} {
		body, contentType, e := openAIImagesEditForm(&AsyncRequest{Model: "gpt-image-2.6-sunburst", Prompt: "杯子", Quality: quality}, "1024x1024")
		require.Nil(t, e)
		_, params, err := mime.ParseMediaType(contentType)
		require.NoError(t, err)
		form, err := multipart.NewReader(bytes.NewReader(body), params["boundary"]).ReadForm(1 << 20)
		require.NoError(t, err)
		if quality == "" {
			assert.NotContains(t, form.Value, "quality")
			continue
		}
		assert.Equal(t, []string{quality}, form.Value["quality"])
	}
}
