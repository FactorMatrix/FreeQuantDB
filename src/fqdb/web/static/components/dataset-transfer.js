export const transferButtons = `<div class="dataset-transfer-actions">
  <button type="button" class="button" data-delete-local aria-label="删除本地数据" aria-haspopup="dialog"
    aria-controls="delete-local-dialog" hidden>删除</button>
  <button type="button" class="button" data-subscribe aria-haspopup="dialog" aria-controls="subscription-editor">订阅</button>
  <button type="button" class="button button-primary" data-download aria-haspopup="dialog" aria-controls="download-dialog">下载</button>
</div>`;

export const transferDialogs = `
  <dialog id="download-dialog" class="drawer" aria-labelledby="download-title"></dialog>
  <dialog id="subscription-editor" class="drawer" aria-labelledby="subscription-title"></dialog>
  <dialog id="delete-local-dialog" class="drawer" aria-labelledby="delete-local-title"></dialog>`;

export function updateSubscribeButton(button, subscription, ready = true) {
  const subscribed = Boolean(subscription && subscription.body.enabled !== false);
  button.disabled = !ready;
  button.textContent = subscribed ? "已订阅" : "订阅";
  button.classList.toggle("is-subscribed", subscribed);
  button.title = ready ? "设置订阅" : "请先读取数据源设置";
}
