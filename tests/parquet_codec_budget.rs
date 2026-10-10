//! The actual Parquet decoder must honor pre-admitted output extents.

use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::compression::{CodecOptions, create_codec};

fn codecs() -> [Compression; 6] {
    [
        Compression::SNAPPY,
        Compression::GZIP(GzipLevel::default()),
        Compression::BROTLI(BrotliLevel::default()),
        Compression::LZ4,
        Compression::LZ4_RAW,
        Compression::ZSTD(ZstdLevel::default()),
    ]
}

#[test]
fn excess_output_cannot_grow_past_admitted_capacity() {
    let payload = vec![42u8; 4 * 1024 * 1024];
    for compression in codecs() {
        let mut codec = create_codec(compression, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut compressed = Vec::new();
        codec.compress(&payload, &mut compressed).unwrap();
        let mut output = Vec::with_capacity(68);
        output.extend_from_slice(&[1, 2, 3, 4]);
        let admitted_capacity = output.capacity();
        assert!(
            codec
                .decompress(&compressed, &mut output, Some(64))
                .is_err()
        );
        assert_eq!(output.capacity(), admitted_capacity);
        assert_eq!(output, [1, 2, 3, 4]);
    }
}

#[test]
fn valid_declared_output_preserves_payload_and_prefix() {
    let payload = vec![42u8; 8192];
    for compression in codecs() {
        let mut codec = create_codec(compression, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut compressed = Vec::new();
        codec.compress(&payload, &mut compressed).unwrap();
        let mut output = vec![1, 2, 3, 4];
        assert_eq!(
            codec
                .decompress(&compressed, &mut output, Some(payload.len()))
                .unwrap(),
            payload.len()
        );
        assert_eq!(&output[..4], &[1, 2, 3, 4]);
        assert_eq!(&output[4..], payload);
    }
}

#[test]
fn streaming_codecs_reject_short_output_and_preserve_unsized_reads() {
    let payload = vec![42u8; 8192];
    for compression in codecs()
        .into_iter()
        .filter(|compression| !matches!(compression, Compression::LZ4 | Compression::LZ4_RAW))
    {
        let mut codec = create_codec(compression, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut compressed = Vec::new();
        codec.compress(&payload, &mut compressed).unwrap();
        assert!(
            codec
                .decompress(&compressed, &mut Vec::new(), Some(payload.len() + 1))
                .is_err()
        );
        let mut output = Vec::new();
        assert_eq!(
            codec.decompress(&compressed, &mut output, None).unwrap(),
            payload.len()
        );
        assert_eq!(output, payload);
    }
}

#[test]
fn legacy_lz4_frame_fallback_cannot_grow_past_admitted_capacity() {
    use std::io::Write;
    let payload = vec![42u8; 4 * 1024 * 1024];
    let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
    encoder.write_all(&payload).unwrap();
    let compressed = encoder.finish().unwrap();
    let mut codec = create_codec(Compression::LZ4, &CodecOptions::default())
        .unwrap()
        .unwrap();
    let mut output = Vec::with_capacity(64);
    let admitted_capacity = output.capacity();
    assert!(
        codec
            .decompress(&compressed, &mut output, Some(64))
            .is_err()
    );
    assert_eq!(output.capacity(), admitted_capacity);
    let mut output = Vec::new();
    assert_eq!(
        codec
            .decompress(&compressed, &mut output, Some(payload.len()))
            .unwrap(),
        payload.len()
    );
    assert_eq!(output, payload);
}

#[test]
fn declared_output_growth_uses_exact_extent_instead_of_geometric_growth() {
    let payload = vec![42u8; 5000];
    for compression in codecs() {
        let mut codec = create_codec(compression, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut compressed = Vec::new();
        codec.compress(&payload, &mut compressed).unwrap();
        let mut output = Vec::with_capacity(4096);
        output.extend_from_slice(&[1, 2, 3, 4]);
        let admitted_extent = output.len() + payload.len();
        assert_eq!(
            codec
                .decompress(&compressed, &mut output, Some(payload.len()))
                .unwrap(),
            payload.len()
        );
        assert_eq!(output.capacity(), admitted_extent);
        assert_eq!(&output[..4], &[1, 2, 3, 4]);
        assert_eq!(&output[4..], payload);
    }
}

#[test]
fn empty_payload_accepts_zero_declared_output_without_touching_prefix() {
    for compression in codecs() {
        let mut codec = create_codec(compression, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut compressed = Vec::new();
        codec.compress(&[], &mut compressed).unwrap();
        let mut output = vec![1, 2, 3, 4];
        let capacity = output.capacity();
        assert_eq!(
            codec.decompress(&compressed, &mut output, Some(0)).unwrap(),
            0
        );
        assert_eq!(output, [1, 2, 3, 4]);
        assert_eq!(output.capacity(), capacity);
    }
}

#[test]
fn corrupt_gzip_checksum_is_rejected_after_exact_output_and_restores_prefix() {
    let payload = vec![42u8; 8192];
    let mut codec = create_codec(
        Compression::GZIP(GzipLevel::default()),
        &CodecOptions::default(),
    )
    .unwrap()
    .unwrap();
    let mut compressed = Vec::new();
    codec.compress(&payload, &mut compressed).unwrap();
    // GZIP ends with the four-byte CRC32 followed by the four-byte input size.
    let checksum_start = compressed.len() - 8;
    compressed[checksum_start] ^= 1;
    let mut output = Vec::with_capacity(payload.len() + 4);
    output.extend_from_slice(&[1, 2, 3, 4]);
    let capacity = output.capacity();
    assert!(
        codec
            .decompress(&compressed, &mut output, Some(payload.len()))
            .is_err()
    );
    assert_eq!(output, [1, 2, 3, 4]);
    assert_eq!(output.capacity(), capacity);
}

#[test]
fn lz4_rejects_short_payload_for_declared_extent_and_restores_prefix() {
    let payload = vec![42u8; 8192];
    for compression in [Compression::LZ4, Compression::LZ4_RAW] {
        let mut codec = create_codec(compression, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut compressed = Vec::new();
        codec.compress(&payload, &mut compressed).unwrap();
        let declared = payload.len() + 1;
        let mut output = Vec::with_capacity(declared + 4);
        output.extend_from_slice(&[1, 2, 3, 4]);
        let capacity = output.capacity();
        assert!(
            codec
                .decompress(&compressed, &mut output, Some(declared))
                .is_err()
        );
        assert_eq!(output, [1, 2, 3, 4]);
        assert_eq!(output.capacity(), capacity);
    }
}

#[test]
fn overflowing_declared_extent_is_rejected_without_touching_output() {
    for compression in codecs() {
        let mut codec = create_codec(compression, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut compressed = Vec::new();
        codec.compress(&[42], &mut compressed).unwrap();
        let mut output = vec![1, 2, 3, 4];
        let capacity = output.capacity();
        assert!(
            codec
                .decompress(&compressed, &mut output, Some(usize::MAX))
                .is_err()
        );
        assert_eq!(output, [1, 2, 3, 4]);
        assert_eq!(output.capacity(), capacity);
    }
}
