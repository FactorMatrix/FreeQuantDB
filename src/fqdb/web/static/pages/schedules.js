import { $ } from "../ui.js";
import { bindSubscriptions, subscriptionSettings } from "../components/subscriptions.js";

export async function schedules(ctx) {
  const view = $("#view");
  view.innerHTML = subscriptionSettings;
  const paint = bindSubscriptions(ctx, view, refresh);

  async function refresh() {
    const { subscriptions, settings } = await ctx.api("settings");
    if (ctx.live()) paint(subscriptions, settings.sources[0]);
  }

  await refresh();
  ctx.poll = refresh;
}
