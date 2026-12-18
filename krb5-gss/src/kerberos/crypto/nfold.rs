// ------------------------- nfold (RFC 3961 §6.1) -------------------------

fn gcd(a: usize, b: usize) -> usize {
    if b == 0 { a } else { gcd(b, a % b) }
}

fn lcm(a: usize, b: usize) -> usize {
    (a / gcd(a, b)) * b
}

/// 将字节数组右旋转 nbits 位。
fn rotate_right(data: &[u8], nbits: usize) -> Vec<u8> {
    let len = data.len();
    let nbytes = (nbits / 8) % len;
    let remain = nbits % 8;
    let mut result = vec![0u8; len];
    for (i, slot) in result.iter_mut().enumerate() {
        let idx1 = (len + i - nbytes) % len;
        let idx2 = (len + i - nbytes - 1) % len;
        if remain == 0 {
            *slot = data[idx1];
        } else {
            *slot = (data[idx1] >> remain) | (data[idx2] << (8 - remain));
        }
    }
    result
}

/// 1's complement 加法 (end-around carry)。
fn add_ones_complement(a: &[u8], b: &[u8]) -> Vec<u8> {
    let n = a.len();
    let mut v: Vec<u16> = a
        .iter()
        .zip(b.iter())
        .map(|(&x, &y)| x as u16 + y as u16)
        .collect();

    loop {
        let has_carry = v.iter().any(|&x| x > 0xff);
        if !has_carry {
            break;
        }

        let mut new_v = vec![0u16; n];
        for i in 0..n {
            let carry_from_next = v[(i + 1) % n] >> 8;
            new_v[i] = (v[i] & 0xff) + carry_from_next;
        }
        v = new_v;
    }

    v.iter().map(|&x| x as u8).collect()
}

/// 将任意长度输入折叠/扩展为 `size` 比特 (size 必须是 8 的倍数)。
///
/// 实现参考 RFC 3961 §6.1 和 Impacket 的 nfold 实现。
///
/// # Panics
///
/// Panics if `size` is not a multiple of 8 bits (callers always pass the RFC 3961
/// key length in bits, e.g. `key_len * 8`).
pub fn nfold(data: &[u8], size: usize) -> Vec<u8> {
    assert!(
        size.is_multiple_of(8),
        "nfold size must be a multiple of 8 bits, got {size}"
    );
    let out_bytes = size / 8;
    let in_bytes = data.len();

    if in_bytes == 0 {
        return vec![0u8; out_bytes];
    }

    let slen = in_bytes;
    let lcm_val = lcm(out_bytes, slen);

    let mut bigstr = Vec::with_capacity(lcm_val);
    for i in 0..(lcm_val / slen) {
        bigstr.extend_from_slice(&rotate_right(data, 13 * i));
    }

    let mut result = vec![0u8; out_bytes];
    let mut first = true;
    for p in (0..lcm_val).step_by(out_bytes) {
        let slice = &bigstr[p..p + out_bytes];
        if first {
            result.copy_from_slice(slice);
            first = false;
        } else {
            result = add_ones_complement(&result, slice);
        }
    }

    result
}
