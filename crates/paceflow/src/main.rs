use paceflow::cli::{Cli, Commands, SyncCommands, SyncScheduleCommands};
use paceflow::commands;

fn main() -> anyhow::Result<()> {
    let context = vca::app::AppContext {
        command: "paceflow",
        title: "Paceflow",
        version: paceflow::cli::VERSION,
        env_prefix: "PACEFLOW",
    };
    let cli: Cli = context.parse();
    // Hooks run inside `git commit` and the scheduled run has no reader, so
    // neither ends with the update notice.
    let wants_notice = match &cli.command {
        Commands::Analytics(command) => vca::update::wants_notice(command),
        Commands::Sync(args) => !matches!(
            &args.command,
            SyncCommands::Schedule(schedule) if matches!(schedule.command, SyncScheduleCommands::Run)
        ),
        Commands::Hooks(_) => false,
    };
    let update_check = vca::update::UpdateCheck::start(context, wants_notice);
    let result = match cli.command {
        Commands::Analytics(vca::cli::Commands::Upgrade(args)) => {
            vca::commands::upgrade::run(args, context).map(|report| {
                if report.upgraded {
                    commands::sync::check_schedule_after_upgrade(&report.exe);
                }
            })
        }
        Commands::Analytics(command) => vca::app::run(command, cli.verbose, context),
        Commands::Sync(args) => commands::sync::run(args),
        Commands::Hooks(args) => commands::hooks::run(args),
    };
    update_check.finish();
    result
}
