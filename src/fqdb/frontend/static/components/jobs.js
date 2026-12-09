export async function waitJob(ctx, id, paint = null) {
  let failedReads = 0;
  for (;;) {
    let job;
    try {
      job = await ctx.act("job_status", { id });
      failedReads = 0;
    } catch (error) {
      const transient = error instanceof TypeError || [408, 502, 503, 504].includes(error.httpStatus)
        || (error.httpStatus === 400 && error.invalidJson);
      if (!transient || ++failedReads > 2) throw error;
    }
    if (job) {
      if (paint) paint(job);
      if (job.status === "complete") return job.result;
      if (job.status === "paused")
        throw Error("此作业已中断，等待手动重新提交。");
      if (["failed", "cancelled"].includes(job.status))
        throw Error(job.error || "作业已取消；已完成的不可变文件保留。");
    }
    await new Promise((resolve) => setTimeout(resolve, 650));
  }
}
