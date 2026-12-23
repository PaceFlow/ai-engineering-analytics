fn main() -> anyhow::Result<()> {
    let context = vca::app::AppContext::VCA;
    let cli: vca::cli::Cli = context.parse();
    let update_check =
        vca::update::UpdateCheck::start(context, vca::update::wants_notice(&cli.command));
    let result = vca::app::run(cli.command, cli.verbose, context);
    update_check.finish();
    result
}
