export function createStreamDomUpdater({
  messages,
  getState,
  annotationUI,
  roleLabel,
  messagesNearBottom,
  stickMessagesToBottomSoon,
  scheduleScrollBottomButtonUpdate
}) {
  const pending = new Set();
  let frame = null;

  function queue(messageId) {
    pending.add(messageId);
    if (frame === null) frame = requestAnimationFrame(flush);
  }

  function flush() {
    frame = null;
    for (const messageId of pending) {
      pending.delete(messageId);
      const message = getState()?.messages?.find((entry) => String(entry.id || "") === messageId);
      const node = messages.querySelector(`[data-message-id="${CSS.escape(messageId)}"]`);
      const bubble = node?.querySelector(".bubble");
      if (!message?.streaming || !node || !bubble) continue;
      node.classList.add("streaming");
      annotationUI.renderStreaming(bubble, message);
      const metaLabel = node.querySelector(".messageMeta span");
      if (metaLabel) metaLabel.textContent = `${roleLabel(message)} · 生成中`;
    }
    if (messagesNearBottom()) stickMessagesToBottomSoon();
    else scheduleScrollBottomButtonUpdate();
  }

  function discardCompleted(patch) {
    for (const message of patch?.messages?.items || []) {
      if (!message?.streaming && message?.id) pending.delete(String(message.id));
    }
  }

  function reset() {
    pending.clear();
    if (frame !== null) cancelAnimationFrame(frame);
    frame = null;
  }

  function discardMessage(messageId) {
    pending.delete(String(messageId || ""));
  }

  return { queue, discardCompleted, discardMessage, reset };
}
