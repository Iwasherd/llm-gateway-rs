#[tokio::main]
async fn main() {
    if let Err(error) = llm_gateway::bootstrap::run().await {
        eprintln!("llm-gateway: {error}");
        std::process::exit(1);
    }
}
