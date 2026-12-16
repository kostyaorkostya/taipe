export default function (pi: any) {
	pi.registerCommand("taipe-branch", {
		description: "Move the leaf back to the first assistant entry (argument 'summarize' adds a branch summary)",
		handler: async (args: string, ctx: any) => {
			await ctx.waitForIdle();
			const first = ctx.sessionManager
				.getEntries()
				.find((e: any) => e.type === "message" && e.message.role === "assistant");
			await ctx.navigateTree(first.id, { summarize: args.trim() === "summarize" });
		},
	});
}
