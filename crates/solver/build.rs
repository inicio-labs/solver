fn main() {
    // embed_migrations! cannot track new migration directories on its own.
    println!("cargo:rerun-if-changed=migrations_postgres");

    // Maker gateway protocol (ADR 0003), the quote feed (docs/quote-feed.md)
    // and the order link (docs/wallet-orders.md), compiled without a system
    // protoc.
    println!("cargo:rerun-if-changed=proto");
    let descriptors = protox::compile(
        [
            "maker/v1/gateway.proto",
            "quote/v1/feed.proto",
            "quote/v1/orders.proto",
        ],
        ["proto"],
    )
    .expect("protos do not compile");
    tonic_prost_build::configure()
        .build_transport(false)
        .compile_fds(descriptors)
        .expect("proto code generation failed");
}
