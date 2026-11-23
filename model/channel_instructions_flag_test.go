package model

import (
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func settingMap(t *testing.T, channel *Channel) map[string]any {
	t.Helper()
	var out map[string]any
	require.NoError(t, common.UnmarshalJsonStr(*channel.Setting, &out))
	return out
}

func TestShouldKeepInstructionsFlagWhenFormSaveOmitsIt(t *testing.T) {
	existing := &Channel{Type: 1, Setting: common.GetPointer(`{"twork_runtime":"omp","twork_wire_api":"responses","twork_instructions_as_developer":true}`)}
	incoming := &Channel{Type: 1, Setting: common.GetPointer(`{"twork_runtime":"omp","twork_wire_api":"responses"}`)}
	require.NoError(t, incoming.PreserveTworkSettings(existing))
	assert.Equal(t, true, settingMap(t, incoming)["twork_instructions_as_developer"])
}

func TestShouldDropInstructionsFlagWhenFormSwitchesChannelToLegacy(t *testing.T) {
	existing := &Channel{Type: 1, Setting: common.GetPointer(`{"twork_runtime":"omp","twork_wire_api":"responses","twork_instructions_as_developer":true}`)}
	incoming := &Channel{Type: 1, Setting: common.GetPointer(`{"twork_runtime":"legacy"}`)}
	require.NoError(t, incoming.PreserveTworkSettings(existing))
	_, present := settingMap(t, incoming)["twork_instructions_as_developer"]
	assert.False(t, present)
}

func TestShouldNotWriteBackStaleFlagWhenStoredKeyWasRemovedBetweenMerges(t *testing.T) {
	// 第一次合并已把 true 补进表单；第二次（锁内）读到库里的键已被删，结果必须保持关闭。
	incoming := &Channel{Type: 1, Setting: common.GetPointer(`{"twork_runtime":"omp","twork_wire_api":"responses","twork_instructions_as_developer":true}`)}
	lockedExisting := &Channel{Type: 1, Setting: common.GetPointer(`{"twork_runtime":"omp","twork_wire_api":"responses"}`)}
	require.NoError(t, incoming.PreserveTworkSettings(lockedExisting))
	_, present := settingMap(t, incoming)["twork_instructions_as_developer"]
	assert.False(t, present)
}
