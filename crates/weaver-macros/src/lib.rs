//! Attribute macros for the `weaver` facade.

use proc_macro::TokenStream;
use quote::quote;
use syn::parse::Parser;
use syn::{FnArg, ItemFn, LitInt, LitStr, Path, parse_macro_input};

#[derive(Default)]
struct MainArgs {
    worker_threads: Option<LitInt>,
    max_blocking_threads: Option<LitInt>,
    krate: Option<Path>,
}

/// Wraps a blocking-style entry point in a default weaver [`Runtime`].
///
/// ```ignore
/// #[weaver::main]
/// fn main(ctx: &mut weaver::Context) -> std::io::Result<()> {
///     let data = weaver::io::fs::read(ctx, "hello.txt").wait(ctx)?;
///     println!("{} bytes", data.len());
///     Ok(())
/// }
/// ```
///
/// The annotated function may take zero or one parameter (`&mut Context`).
/// The generated synchronous function keeps the original name, visibility and
/// return type; it builds a runtime and runs the body with `Runtime::block_on`.
/// The return type must therefore satisfy `block_on`'s `Send + 'static` bound.
///
/// Options:
/// * `worker_threads = N` — number of worker threads (default: available
///   parallelism);
/// * `max_blocking_threads = N` — blocking pool limit;
/// * `crate = "path"` — alternate path to the `weaver` crate (default
///   `::weaver`).
///
/// `#[weaver::main]` is for `fn` entry points; `async fn` is rejected because
/// weaver tasks are blocking-style closures.
///
/// [`Runtime`]: https://docs.rs/weaver
#[proc_macro_attribute]
pub fn main(attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ItemFn);
    let mut args = MainArgs::default();

    if !attr.is_empty() {
        let parser = syn::meta::parser(|meta| {
            if meta.path.is_ident("worker_threads") {
                args.worker_threads = Some(meta.value()?.parse()?);
                Ok(())
            } else if meta.path.is_ident("max_blocking_threads") {
                args.max_blocking_threads = Some(meta.value()?.parse()?);
                Ok(())
            } else if meta.path.is_ident("crate") {
                let lit: LitStr = meta.value()?.parse()?;
                let path = syn::parse_str::<Path>(&lit.value())
                    .map_err(|err| meta.error(err.to_string()))?;
                args.krate = Some(path);
                Ok(())
            } else {
                Err(meta.error(
                    "unsupported weaver::main option (supported: worker_threads, max_blocking_threads, crate)",
                ))
            }
        });
        if let Err(err) = parser.parse(attr) {
            return err.to_compile_error().into();
        }
    }

    match expand(input, args) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

fn expand(input: ItemFn, args: MainArgs) -> syn::Result<proc_macro2::TokenStream> {
    let sig = &input.sig;
    if sig.asyncness.is_some() {
        return Err(syn::Error::new_spanned(
            sig.asyncness,
            "weaver::main functions are blocking-style (no async/await); write `fn main(ctx: &mut Context)`",
        ));
    }
    if let Some(constness) = sig.constness {
        return Err(syn::Error::new_spanned(
            constness,
            "weaver::main cannot be applied to a `const fn`",
        ));
    }
    if let Some(unsafety) = sig.unsafety {
        return Err(syn::Error::new_spanned(
            unsafety,
            "weaver::main cannot be applied to an `unsafe fn`",
        ));
    }
    if let Some(abi) = sig.abi.as_ref() {
        return Err(syn::Error::new_spanned(
            abi,
            "weaver::main cannot be applied to a function with an explicit ABI",
        ));
    }
    if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
        return Err(syn::Error::new_spanned(
            &sig.generics,
            "weaver::main does not support generic functions",
        ));
    }
    if let Some(variadic) = sig.variadic.as_ref() {
        return Err(syn::Error::new_spanned(
            variadic,
            "weaver::main does not support variadic functions",
        ));
    }

    let mut ctx_pat = None;
    match sig.inputs.len() {
        0 => {}
        1 => match &sig.inputs[0] {
            FnArg::Receiver(receiver) => {
                return Err(syn::Error::new_spanned(
                    receiver,
                    "weaver::main cannot be applied to a method with `self`",
                ));
            }
            FnArg::Typed(pat_type) => {
                ctx_pat = Some(pat_type.pat.as_ref());
            }
        },
        _ => {
            return Err(syn::Error::new_spanned(
                &sig.inputs,
                "weaver::main functions take at most one parameter (`ctx: &mut Context`)",
            ));
        }
    }
    if let Some(pat) = ctx_pat {
        // The parameter must be a plain binding, not a destructuring pattern.
        if !matches!(pat, syn::Pat::Ident(_) | syn::Pat::Wild(_)) {
            return Err(syn::Error::new_spanned(
                pat,
                "weaver::main parameter must be a simple `ctx` binding",
            ));
        }
    }

    let krate: Path = args
        .krate
        .unwrap_or_else(|| syn::parse_quote!(::weaver));
    let name = &sig.ident;
    let vis = &input.vis;
    let output = &sig.output;
    let attrs = &input.attrs;
    let block = &input.block;

    let worker_threads = args
        .worker_threads
        .map(|n| quote!(.worker_threads(#n)))
        .unwrap_or_default();
    let max_blocking_threads = args
        .max_blocking_threads
        .map(|n| quote!(.max_blocking_threads(#n)))
        .unwrap_or_default();

    let closure = match ctx_pat {
        Some(pat) => quote! {
            move |__weaver_ctx: &mut #krate::Context| {
                let #pat = __weaver_ctx;
                #block
            }
        },
        None => quote! {
            move |__weaver_ctx: &mut #krate::Context| {
                let _ = __weaver_ctx;
                #block
            }
        },
    };

    Ok(quote! {
        #(#attrs)*
        #vis fn #name() #output {
            let __weaver_rt = #krate::Runtime::builder()
                #worker_threads
                #max_blocking_threads
                .build();
            __weaver_rt.block_on(#closure)
        }
    })
}
