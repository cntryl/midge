use super::*;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
mod tables;

fn footer() -> Footer {
    Footer {
        length: 432,
        points: Some(BlockHandle::new(192, 48)),
        ranges: Some(BlockHandle::new(240, 48)),
        properties: BlockHandle::new(288, 48),
        table: [7; 16],
    }
}

#[test]
fn should_reject_a_corrupted_footer_before_using_its_handles() {
    // Arrange
    let expected = footer();
    let encoded = expected.encode().unwrap();

    // Act
    let read = Footer::decode(&encoded, 432, [7; 16]);

    // Assert
    assert_eq!(read.unwrap(), expected);
    assert_eq!(encoded.len(), 96);
    assert_eq!(&encoded[80..88], b"MDGSST12");
    assert_eq!(&encoded[88..92], &[12, 0, 96, 0]);
    assert!(Footer::decode(&encoded, 431, [7; 16]).is_err());
    assert!(Footer::decode(&encoded, 432, [8; 16]).is_err());
    for index in 0..encoded.len() {
        assert!(Footer::decode(&encoded[..index], 432, [7; 16]).is_err());
        let mut damaged = encoded;
        damaged[index] ^= 1;
        assert!(Footer::decode(&damaged, 432, [7; 16]).is_err());
    }
}

#[test]
fn should_reject_overlapping_handles_even_with_a_valid_checksum() {
    // Arrange
    let mut bytes = footer().encode().unwrap();
    bytes[32..40].copy_from_slice(&230_u64.to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..92]);
    bytes[92..].copy_from_slice(&crc.to_le_bytes());

    // Act
    let decoded = Footer::decode(&bytes, 432, [7; 16]);

    // Assert
    assert!(matches!(decoded, Err(MidgeError::Corruption(_))));
    let mut invalid = footer();
    invalid.properties.offset = u64::MAX;
    assert!(invalid.encode().is_err());
}

#[test]
fn should_charge_the_exact_decoded_page_until_its_last_pin_is_released() {
    for codec in [
        CompressionAlgo::None,
        CompressionAlgo::Lz4,
        CompressionAlgo::Zstd3,
        CompressionAlgo::Zstd9,
    ] {
        // Arrange
        let decoded = vec![42; 32 * 1024];
        let bytes =
            encode_frame(Kind::Points, 13, &decoded, &CompressionPolicy::Fixed(codec)).unwrap();
        let pool = ResourceBudget::new(decoded.len());
        let memory = ReadMemory::from(pool.clone());

        // Act
        let page = decode_frame(&bytes, Kind::Points, Some(13), &memory).unwrap();
        let pinned = Arc::clone(&page);
        drop(page);
        let blocked = decode_frame(&bytes, Kind::Points, Some(13), &memory);

        // Assert
        assert_eq!(pinned.data(), decoded);
        assert_eq!(bytes[9], codec.to_u8());
        assert_eq!(pool.used(), decoded.len());
        assert!(matches!(blocked, Err(MidgeError::ResourceLimit(_))));
        drop(pinned);
        assert_eq!(pool.used(), 0);
    }
}

#[test]
fn should_reject_invalid_frames_before_allocating_decoded_bytes() {
    // Arrange
    let pool = ResourceBudget::new(1024);
    let memory = ReadMemory::from(pool.clone());
    let bytes = encode_frame(Kind::Ranges, 5, b"xyz", &CompressionPolicy::None).unwrap();

    // Act
    let wrong_type = decode_frame(&bytes, Kind::Points, Some(5), &memory);
    let wrong_ordinal = decode_frame(&bytes, Kind::Ranges, Some(4), &memory);

    // Assert
    assert_eq!(bytes.len(), 23);
    assert!(wrong_type.is_err() && wrong_ordinal.is_err());
    for i in 0..bytes.len() {
        let mut corrupt = bytes.clone();
        corrupt[i] ^= 1;
        assert!(decode_frame(&corrupt, Kind::Ranges, Some(5), &memory).is_err());
        assert!(decode_frame(&bytes[..i], Kind::Ranges, Some(5), &memory).is_err());
    }
    for position in [4, 9, 10] {
        let mut corrupt = bytes.clone();
        corrupt[position] = 255;
        let crc = crc32c::crc32c(&corrupt[..19]);
        corrupt[19..].copy_from_slice(&crc.to_le_bytes());
        assert!(decode_frame(&corrupt, Kind::Ranges, Some(5), &memory).is_err());
    }
    assert_eq!(pool.peak(), 0);
}
