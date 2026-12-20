module bcd_kinds
  use, intrinsic :: iso_fortran_env, only: real64, int64
  implicit none
  private
  public :: dp, i8
  integer, parameter :: dp = real64
  integer, parameter :: i8 = int64
end module bcd_kinds

module bcd_rng
  use bcd_kinds
  implicit none
  private
  public :: rng_t, rng_seed, rng_next, rng_gauss, fnv1a

  real(dp), parameter :: MRG_M1 = 4294967087.0_dp
  real(dp), parameter :: MRG_M2 = 4294944443.0_dp
  real(dp), parameter :: MRG_A12 = 1403580.0_dp
  real(dp), parameter :: MRG_A13N = 810728.0_dp
  real(dp), parameter :: MRG_A21 = 527612.0_dp
  real(dp), parameter :: MRG_A23N = 1370589.0_dp
  real(dp), parameter :: MRG_NORM = 2.328306549295727688e-10_dp
  integer, parameter :: RNG_WARMUP = 64

  type :: rng_t
    real(dp) :: s(6) = 1.0_dp
  end type rng_t

contains

  subroutine rng_seed(g, a, b, c, d)
    type(rng_t), intent(out) :: g
    integer(i8), intent(in) :: a, b, c, d
    integer(i8), parameter :: R1 = 4294967086_i8, R2 = 4294944442_i8
    integer(i8) :: ar, br, cr, dr
    integer :: i
    real(dp) :: u
    ar = modulo(a, R1)
    br = modulo(b, R1)
    cr = modulo(c, R1)
    dr = modulo(d, R1)
    g%s(1) = real(modulo(ar + 1_i8, R1) + 1_i8, dp)
    g%s(2) = real(modulo(br * 7919_i8 + 13_i8, R1) + 1_i8, dp)
    g%s(3) = real(modulo(cr * 104729_i8 + 71_i8, R1) + 1_i8, dp)
    g%s(4) = real(modulo(ar / 3_i8 + dr * 31_i8 + 7_i8, R2) + 1_i8, dp)
    g%s(5) = real(modulo(br * 611953_i8 + cr * 15485863_i8 + 5_i8, R2) + 1_i8, dp)
    g%s(6) = real(modulo(dr * 32452843_i8 + ar + 3_i8, R2) + 1_i8, dp)
    do i = 1, RNG_WARMUP
      u = rng_next(g)
    end do
  end subroutine rng_seed

  function rng_next(g) result(u)
    type(rng_t), intent(inout) :: g
    real(dp) :: u, p1, p2
    integer(i8) :: k
    p1 = MRG_A12 * g%s(2) - MRG_A13N * g%s(1)
    k = int(p1 / MRG_M1, i8)
    p1 = p1 - real(k, dp) * MRG_M1
    if (p1 < 0.0_dp) p1 = p1 + MRG_M1
    g%s(1) = g%s(2)
    g%s(2) = g%s(3)
    g%s(3) = p1
    p2 = MRG_A21 * g%s(6) - MRG_A23N * g%s(4)
    k = int(p2 / MRG_M2, i8)
    p2 = p2 - real(k, dp) * MRG_M2
    if (p2 < 0.0_dp) p2 = p2 + MRG_M2
    g%s(4) = g%s(5)
    g%s(5) = g%s(6)
    g%s(6) = p2
    if (p1 > p2) then
      u = (p1 - p2) * MRG_NORM
    else
      u = (p1 - p2 + MRG_M1) * MRG_NORM
    end if
  end function rng_next

  function rng_gauss(g) result(z)
    type(rng_t), intent(inout) :: g
    real(dp) :: z, u1, u2
    real(dp), parameter :: TWO_PI = 6.283185307179586476925_dp
    u1 = rng_next(g)
    u2 = rng_next(g)
    z = sqrt(-2.0_dp * log(u1)) * cos(TWO_PI * u2)
  end function rng_gauss

  function fnv1a(s) result(h)
    character(len=*), intent(in) :: s
    integer(i8) :: h
    integer(i8), parameter :: MASK32 = 4294967296_i8
    integer :: i
    h = 2166136261_i8
    do i = 1, len(s)
      h = ieor(h, int(iachar(s(i:i)), i8))
      h = modulo(h * 16777619_i8, MASK32)
    end do
  end function fnv1a

end module bcd_rng

module bcd_stats
  use bcd_kinds
  implicit none
  private
  public :: argsort, median, scaled_mad, hodges_lehmann, HL_CAP, MAD_SCALE

  integer, parameter :: HL_CAP = 512
  real(dp), parameter :: MAD_SCALE = 1.482602218505602_dp

contains

  subroutine argsort(x, idx)
    real(dp), intent(in) :: x(:)
    integer, intent(out) :: idx(:)
    integer, allocatable :: tmp(:)
    integer :: n, width, lo, mid, hi, i, j, k
    n = size(x)
    do i = 1, n
      idx(i) = i
    end do
    if (n < 2) return
    allocate(tmp(n))
    width = 1
    do while (width < n)
      lo = 1
      do while (lo <= n)
        mid = min(lo + width - 1, n)
        hi = min(lo + 2 * width - 1, n)
        i = lo
        j = mid + 1
        k = lo
        do while (i <= mid .and. j <= hi)
          if (x(idx(j)) < x(idx(i))) then
            tmp(k) = idx(j)
            j = j + 1
          else
            tmp(k) = idx(i)
            i = i + 1
          end if
          k = k + 1
        end do
        do while (i <= mid)
          tmp(k) = idx(i)
          i = i + 1
          k = k + 1
        end do
        do while (j <= hi)
          tmp(k) = idx(j)
          j = j + 1
          k = k + 1
        end do
        lo = lo + 2 * width
      end do
      idx(1:n) = tmp(1:n)
      width = width * 2
    end do
  end subroutine argsort

  function median(x) result(m)
    real(dp), intent(in) :: x(:)
    real(dp) :: m
    integer, allocatable :: idx(:)
    integer :: n
    n = size(x)
    if (n == 0) then
      m = 0.0_dp
      return
    end if
    allocate(idx(n))
    call argsort(x, idx)
    if (mod(n, 2) == 1) then
      m = x(idx((n + 1) / 2))
    else
      m = 0.5_dp * x(idx(n / 2)) + 0.5_dp * x(idx(n / 2 + 1))
    end if
  end function median

  function scaled_mad(x) result(s)
    real(dp), intent(in) :: x(:)
    real(dp) :: s, m
    real(dp), allocatable :: dev(:)
    if (size(x) == 0) then
      s = 0.0_dp
      return
    end if
    m = median(x)
    allocate(dev(size(x)))
    dev = abs(x - m)
    s = MAD_SCALE * median(dev)
  end function scaled_mad

  function hodges_lehmann(before, after) result(shift)
    real(dp), intent(in) :: before(:), after(:)
    real(dp) :: shift
    real(dp), allocatable :: diffs(:)
    integer :: mb, ma, b0, i, j, k
    mb = min(size(before), HL_CAP)
    ma = min(size(after), HL_CAP)
    if (mb == 0 .or. ma == 0) then
      shift = 0.0_dp
      return
    end if
    b0 = size(before) - mb
    allocate(diffs(mb * ma))
    k = 0
    do i = 1, mb
      do j = 1, ma
        k = k + 1
        diffs(k) = after(j) - before(b0 + i)
      end do
    end do
    shift = median(diffs)
  end function hodges_lehmann

end module bcd_stats

module bcd_energy
  use bcd_kinds
  use bcd_rng
  use bcd_stats
  implicit none
  private
  public :: segment_t, prepare_segment, scan_split, perm_test, detect, brute_force_q

  real(dp), parameter :: Q_TOL = 1.0e-12_dp

  type :: segment_t
    integer :: n = 0
    logical :: flat = .true.
    real(dp) :: wtot = 0.0_dp
    real(dp), allocatable :: sv(:)
    real(dp), allocatable :: trank(:)
    integer, allocatable :: rk(:)
  end type segment_t

contains

  subroutine prepare_segment(x, sg)
    real(dp), intent(in) :: x(:)
    type(segment_t), intent(out) :: sg
    integer, allocatable :: idx(:)
    integer :: n, k
    real(dp) :: c, pre, tot
    n = size(x)
    sg%n = n
    allocate(sg%sv(n), sg%trank(n), sg%rk(n), idx(n))
    if (n == 0) return
    call argsort(x, idx)
    if (mod(n, 2) == 1) then
      c = x(idx((n + 1) / 2))
    else
      c = 0.5_dp * x(idx(n / 2)) + 0.5_dp * x(idx(n / 2 + 1))
    end if
    do k = 1, n
      sg%sv(k) = x(idx(k)) - c
      sg%rk(idx(k)) = k
    end do
    sg%flat = .not. (sg%sv(n) > sg%sv(1))
    tot = sum(sg%sv)
    pre = 0.0_dp
    do k = 1, n
      sg%trank(k) = sg%sv(k) * real(k - 1, dp) - pre + (tot - pre - sg%sv(k)) &
                    - sg%sv(k) * real(n - k, dp)
      pre = pre + sg%sv(k)
    end do
    sg%wtot = 0.5_dp * sum(sg%trank)
  end subroutine prepare_segment

  subroutine scan_split(sg, ord, tlo, thi, fc, fs, qbest, tbest)
    type(segment_t), intent(in) :: sg
    integer, intent(in) :: ord(:)
    integer, intent(in) :: tlo, thi
    integer, intent(inout) :: fc(:)
    real(dp), intent(inout) :: fs(:)
    real(dp), intent(out) :: qbest
    integer, intent(out) :: tbest
    integer :: n, t, r, k, cnt
    real(dp) :: v, sl, a, wl, wr, psum, cross, q, m, nn
    n = sg%n
    fc(1:n) = 0
    fs(1:n) = 0.0_dp
    wl = 0.0_dp
    wr = sg%wtot
    psum = 0.0_dp
    qbest = -huge(1.0_dp)
    tbest = 0
    do t = 1, min(thi, n - 1)
      r = ord(t)
      v = sg%sv(r)
      cnt = 0
      sl = 0.0_dp
      k = r - 1
      do while (k > 0)
        cnt = cnt + fc(k)
        sl = sl + fs(k)
        k = k - iand(k, -k)
      end do
      a = v * real(cnt, dp) - sl + (psum - sl) - v * real(t - 1 - cnt, dp)
      k = r
      do while (k <= n)
        fc(k) = fc(k) + 1
        fs(k) = fs(k) + v
        k = k + iand(k, -k)
      end do
      psum = psum + v
      wl = wl + a
      wr = wr - (sg%trank(r) - a)
      if (t >= tlo .and. t >= 2 .and. n - t >= 2) then
        m = real(t, dp)
        nn = real(n - t, dp)
        cross = sg%wtot - wl - wr
        q = (m * nn / (m + nn)) * (2.0_dp * cross / (m * nn) &
            - 2.0_dp * wl / (m * (m - 1.0_dp)) - 2.0_dp * wr / (nn * (nn - 1.0_dp)))
        if (q > qbest) then
          qbest = q
          tbest = t
        end if
      end if
    end do
  end subroutine scan_split

  function brute_force_q(x, t) result(q)
    real(dp), intent(in) :: x(:)
    integer, intent(in) :: t
    real(dp) :: q, wl, wr, cross, m, nn
    integer :: n, i, j
    n = size(x)
    wl = 0.0_dp
    wr = 0.0_dp
    cross = 0.0_dp
    do i = 1, n
      do j = i + 1, n
        if (j <= t) then
          wl = wl + abs(x(i) - x(j))
        else if (i > t) then
          wr = wr + abs(x(i) - x(j))
        else
          cross = cross + abs(x(i) - x(j))
        end if
      end do
    end do
    m = real(t, dp)
    nn = real(n - t, dp)
    q = (m * nn / (m + nn)) * (2.0_dp * cross / (m * nn) &
        - 2.0_dp * wl / (m * (m - 1.0_dp)) - 2.0_dp * wr / (nn * (nn - 1.0_dp)))
  end function brute_force_q

  subroutine perm_test(sg, tlo, thi, qobs, nperm, alpha, g, fc, fs, pval, significant)
    type(segment_t), intent(in) :: sg
    integer, intent(in) :: tlo, thi, nperm
    real(dp), intent(in) :: qobs, alpha
    type(rng_t), intent(inout) :: g
    integer, intent(inout) :: fc(:)
    real(dp), intent(inout) :: fs(:)
    real(dp), intent(out) :: pval
    logical, intent(out) :: significant
    integer, allocatable :: ord(:)
    integer :: b, i, j, tmp, exceed, limit, used, tb, n
    real(dp) :: q, tol
    n = sg%n
    allocate(ord(n))
    ord = sg%rk
    limit = int(alpha * real(nperm + 1, dp) + 1.0e-9_dp) - 1
    tol = Q_TOL * max(1.0_dp, abs(qobs))
    exceed = 0
    used = 0
    do b = 1, nperm
      do i = n, 2, -1
        j = min(i, 1 + int(rng_next(g) * real(i, dp)))
        tmp = ord(i)
        ord(i) = ord(j)
        ord(j) = tmp
      end do
      call scan_split(sg, ord, tlo, thi, fc, fs, q, tb)
      used = b
      if (q >= qobs - tol) exceed = exceed + 1
      if (exceed > limit) exit
    end do
    pval = real(1 + exceed, dp) / real(1 + used, dp)
    significant = (used == nperm) .and. (exceed <= limit)
  end subroutine perm_test

  subroutine detect(x, minseg, nperm, alpha, seed, key, cp, pv, qv)
    real(dp), intent(in) :: x(:)
    integer, intent(in) :: minseg, nperm
    real(dp), intent(in) :: alpha
    integer(i8), intent(in) :: seed, key
    integer, allocatable, intent(out) :: cp(:)
    real(dp), allocatable, intent(out) :: pv(:), qv(:)
    integer, allocatable :: stk(:, :), found(:), fc(:)
    real(dp), allocatable :: fs(:), pk(:), qk(:)
    type(segment_t) :: sg
    type(rng_t) :: g
    integer :: n, top, lo, hi, L, t, nf, i, j, k, tmp, worst, tb
    real(dp) :: q, p, worstp
    logical :: sig

    n = size(x)
    allocate(stk(2, n + 2), found(n + 1), fc(n + 1), fs(n + 1), pk(n + 1), qk(n + 1))
    nf = 0
    top = 0
    if (n >= 2 * minseg) then
      top = 1
      stk(1, 1) = 1
      stk(2, 1) = n
    end if

    do while (top > 0)
      lo = stk(1, top)
      hi = stk(2, top)
      top = top - 1
      L = hi - lo + 1
      if (L < 2 * minseg) cycle
      call prepare_segment(x(lo:hi), sg)
      if (sg%flat) cycle
      call scan_split(sg, sg%rk, minseg, L - minseg, fc, fs, q, t)
      if (t == 0) cycle
      if (.not. (q > 0.0_dp)) cycle
      call rng_seed(g, seed, key, int(lo, i8), int(hi, i8))
      call perm_test(sg, minseg, L - minseg, q, nperm, alpha, g, fc, fs, p, sig)
      if (.not. sig) cycle
      nf = nf + 1
      found(nf) = lo + t
      top = top + 1
      stk(1, top) = lo
      stk(2, top) = lo + t - 1
      top = top + 1
      stk(1, top) = lo + t
      stk(2, top) = hi
    end do

    do i = 2, nf
      tmp = found(i)
      j = i - 1
      do while (j >= 1)
        if (found(j) <= tmp) exit
        found(j + 1) = found(j)
        j = j - 1
      end do
      found(j + 1) = tmp
    end do

    do
      if (nf == 0) exit
      worst = 0
      worstp = -1.0_dp
      do k = 1, nf
        if (k == 1) then
          lo = 1
        else
          lo = found(k - 1)
        end if
        if (k == nf) then
          hi = n
        else
          hi = found(k + 1) - 1
        end if
        L = hi - lo + 1
        t = found(k) - lo
        call prepare_segment(x(lo:hi), sg)
        sig = .false.
        p = 1.0_dp
        q = 0.0_dp
        if (.not. sg%flat) then
          call scan_split(sg, sg%rk, t, t, fc, fs, q, tb)
          if (tb == t .and. q > 0.0_dp) then
            call rng_seed(g, seed, key, int(lo, i8) + int(n, i8) * 31_i8, int(hi, i8) + int(t, i8) * 131071_i8)
            call perm_test(sg, minseg, L - minseg, q, nperm, alpha, g, fc, fs, p, sig)
          else
            q = 0.0_dp
          end if
        end if
        pk(k) = p
        qk(k) = q
        if (.not. sig) then
          if (p > worstp) then
            worstp = p
            worst = k
          end if
        end if
      end do
      if (worst == 0) exit
      do k = worst, nf - 1
        found(k) = found(k + 1)
      end do
      nf = nf - 1
    end do

    allocate(cp(nf), pv(nf), qv(nf))
    cp(1:nf) = found(1:nf)
    pv(1:nf) = pk(1:nf)
    qv(1:nf) = qk(1:nf)
  end subroutine detect

end module bcd_energy

module bcd_io
  use bcd_kinds
  use, intrinsic :: ieee_arithmetic, only: ieee_is_finite
  implicit none
  private
  public :: read_line, split_csv, parse_real, parse_int, fmt_sig, fmt_fixed, fmt_int, fmt_signed, json_escape
  public :: FIELD_LEN, MAX_FIELDS

  integer, parameter :: FIELD_LEN = 256
  integer, parameter :: MAX_FIELDS = 8

contains

  subroutine read_line(unit, line, ios)
    integer, intent(in) :: unit
    character(len=:), allocatable, intent(out) :: line
    integer, intent(out) :: ios
    character(len=1024) :: buf
    integer :: sz
    line = ''
    do
      read(unit, '(A)', advance='no', iostat=ios, size=sz) buf
      if (is_iostat_eor(ios)) then
        line = line // buf(1:sz)
        ios = 0
        exit
      else if (ios == 0) then
        line = line // buf(1:sz)
      else
        if (len(line) > 0 .and. is_iostat_end(ios)) ios = 0
        exit
      end if
    end do
    if (len(line) > 0) then
      if (line(len(line):len(line)) == achar(13)) line = line(1:len(line) - 1)
    end if
  end subroutine read_line

  subroutine split_csv(line, fields, nf, ok)
    character(len=*), intent(in) :: line
    character(len=FIELD_LEN), intent(out) :: fields(MAX_FIELDS)
    integer, intent(out) :: nf
    logical, intent(out) :: ok
    integer :: i, n, flen
    logical :: inq, wasq
    character(len=1) :: c
    character(len=FIELD_LEN) :: cur
    fields = ''
    nf = 0
    ok = .true.
    n = len(line)
    cur = ''
    flen = 0
    inq = .false.
    wasq = .false.
    i = 1
    do while (i <= n)
      c = line(i:i)
      if (inq) then
        if (c == '"') then
          if (i < n) then
            if (line(i + 1:i + 1) == '"') then
              call push_char('"')
              i = i + 2
              cycle
            end if
          end if
          inq = .false.
        else
          call push_char(c)
        end if
      else
        if (c == '"' .and. len_trim(cur(1:max(flen, 1))) == 0 .and. .not. wasq) then
          inq = .true.
          wasq = .true.
          flen = 0
          cur = ''
        else if (c == ',') then
          call finish_field()
        else if (c == achar(9)) then
          call push_char(' ')
        else
          call push_char(c)
        end if
      end if
      i = i + 1
    end do
    if (inq) ok = .false.
    call finish_field()

  contains

    subroutine push_char(ch)
      character(len=1), intent(in) :: ch
      if (flen >= FIELD_LEN) then
        ok = .false.
        return
      end if
      flen = flen + 1
      cur(flen:flen) = ch
    end subroutine push_char

    subroutine finish_field()
      nf = nf + 1
      if (nf <= MAX_FIELDS) then
        if (wasq) then
          fields(nf) = cur
        else
          fields(nf) = adjustl(cur)
        end if
      end if
      cur = ''
      flen = 0
      wasq = .false.
    end subroutine finish_field

  end subroutine split_csv

  subroutine parse_real(s, v, ok)
    character(len=*), intent(in) :: s
    real(dp), intent(out) :: v
    logical, intent(out) :: ok
    character(len=:), allocatable :: t
    integer :: i, n, ios, digits, expdigits
    logical :: seen_dot, seen_exp
    character(len=1) :: c
    v = 0.0_dp
    ok = .false.
    t = trim(adjustl(s))
    n = len(t)
    if (n == 0 .or. n > 64) return
    digits = 0
    expdigits = 0
    seen_dot = .false.
    seen_exp = .false.
    do i = 1, n
      c = t(i:i)
      if (c >= '0' .and. c <= '9') then
        if (seen_exp) then
          expdigits = expdigits + 1
        else
          digits = digits + 1
        end if
      else if (c == '+' .or. c == '-') then
        if (i == 1) cycle
        if (t(i - 1:i - 1) == 'e' .or. t(i - 1:i - 1) == 'E') cycle
        return
      else if (c == '.') then
        if (seen_dot .or. seen_exp) return
        seen_dot = .true.
      else if (c == 'e' .or. c == 'E') then
        if (seen_exp .or. digits == 0) return
        seen_exp = .true.
      else
        return
      end if
    end do
    if (digits == 0) return
    if (seen_exp .and. expdigits == 0) return
    read(t, *, iostat=ios) v
    if (ios /= 0) return
    ok = ieee_is_finite(v)
  end subroutine parse_real

  subroutine parse_int(s, v, ok)
    character(len=*), intent(in) :: s
    integer(i8), intent(out) :: v
    logical, intent(out) :: ok
    character(len=:), allocatable :: t
    integer :: i, n, ios
    v = 0_i8
    ok = .false.
    t = trim(adjustl(s))
    n = len(t)
    if (n == 0 .or. n > 18) return
    do i = 1, n
      if (t(i:i) >= '0' .and. t(i:i) <= '9') cycle
      if (i == 1 .and. n > 1 .and. (t(i:i) == '-' .or. t(i:i) == '+')) cycle
      return
    end do
    read(t, *, iostat=ios) v
    ok = (ios == 0)
  end subroutine parse_int

  function fix_leading(s) result(r)
    character(len=*), intent(in) :: s
    character(len=:), allocatable :: r
    r = trim(adjustl(s))
    if (len(r) == 0) then
      r = '0'
    else if (r(1:1) == '.') then
      r = '0' // r
    else if (len(r) >= 2) then
      if (r(1:2) == '-.') r = '-0' // r(2:)
    end if
  end function fix_leading

  function fmt_fixed(x, decimals) result(r)
    real(dp), intent(in) :: x
    integer, intent(in) :: decimals
    character(len=:), allocatable :: r
    character(len=64) :: buf
    character(len=16) :: f
    write(f, '(A,I0,A)') '(F0.', decimals, ')'
    write(buf, f) x
    r = fix_leading(buf)
  end function fmt_fixed

  function fmt_sig(x, sig) result(r)
    real(dp), intent(in) :: x
    integer, intent(in) :: sig
    character(len=:), allocatable :: r
    character(len=64) :: buf
    character(len=24) :: f
    real(dp) :: ax
    integer :: mag, decimals, k
    if (x == 0.0_dp) then
      r = '0'
      return
    end if
    ax = abs(x)
    if (ax >= 1.0e15_dp .or. ax < 1.0e-5_dp) then
      write(f, '(A,I0,A)') '(ES40.', max(sig - 1, 1), 'E3)'
      write(buf, f) x
      r = trim(adjustl(buf))
      return
    end if
    mag = floor(log10(ax))
    decimals = min(max(sig - 1 - mag, 0), 15)
    write(f, '(A,I0,A)') '(F0.', decimals, ')'
    write(buf, f) x
    r = fix_leading(buf)
    if (index(r, '.') > 0) then
      k = len(r)
      do while (k > 1)
        if (r(k:k) /= '0') exit
        k = k - 1
      end do
      if (r(k:k) == '.') k = k - 1
      r = r(1:k)
    end if
    if (r == '-0') r = '0'
  end function fmt_sig

  function fmt_signed(x, sig) result(r)
    real(dp), intent(in) :: x
    integer, intent(in) :: sig
    character(len=:), allocatable :: r
    r = fmt_sig(x, sig)
    if (x > 0.0_dp) r = '+' // r
  end function fmt_signed

  function fmt_int(k) result(r)
    integer(i8), intent(in) :: k
    character(len=:), allocatable :: r
    character(len=32) :: buf
    write(buf, '(I0)') k
    r = trim(buf)
  end function fmt_int

  function json_escape(s) result(r)
    character(len=*), intent(in) :: s
    character(len=:), allocatable :: r
    character(len=6) :: u
    integer :: i, code
    r = ''
    do i = 1, len(s)
      code = iachar(s(i:i))
      if (s(i:i) == '"') then
        r = r // '\"'
      else if (s(i:i) == '\') then
        r = r // '\\'
      else if (code < 32 .or. code == 127) then
        write(u, '(A,Z4.4)') '\u', code
        r = r // u
      else
        r = r // s(i:i)
      end if
    end do
  end function json_escape

end module bcd_io

program BenchmarkChangepointDetector
  use, intrinsic :: iso_fortran_env, only: input_unit, output_unit, error_unit
  use, intrinsic :: ieee_exceptions, only: ieee_set_flag, ieee_all
  use bcd_kinds
  use bcd_rng
  use bcd_stats
  use bcd_energy
  use bcd_io
  implicit none

  character(len=*), parameter :: TOOL_NAME = 'BenchmarkChangepointDetector'
  character(len=*), parameter :: TOOL_VERSION = '1.0.0'
  integer, parameter :: NAME_LEN = 128
  integer, parameter :: LABEL_LEN = 64
  integer, parameter :: EXIT_OK = 0
  integer, parameter :: EXIT_FINDINGS = 1
  integer, parameter :: EXIT_USAGE = 2
  integer, parameter :: MAX_BAD_REPORTED = 5
  integer, parameter :: KIND_MINOR = 0
  integer, parameter :: KIND_REGRESSION = 1
  integer, parameter :: KIND_IMPROVEMENT = 2
  integer, parameter :: FAIL_REGRESSION = 0
  integer, parameter :: FAIL_ANY = 1
  integer, parameter :: FAIL_NONE = 2

  type :: config_t
    character(len=1024) :: input = ''
    logical :: lower_is_better = .true.
    real(dp) :: alpha = 0.01_dp
    integer :: permutations = 999
    integer :: min_segment = 3
    real(dp) :: min_rel = 2.0_dp
    real(dp) :: min_abs = 0.0_dp
    integer :: recent = 0
    integer :: window = 0
    integer(i8) :: seed = 1_i8
    logical :: json = .false.
    integer :: fail_on = FAIL_REGRESSION
    logical :: strict = .false.
  end type config_t

  type :: change_t
    integer :: idx = 0
    integer :: nbefore = 0
    integer :: nafter = 0
    integer :: kind = KIND_MINOR
    logical :: has_pct = .false.
    logical :: has_effect = .false.
    logical :: in_recent = .true.
    logical :: failing = .false.
    real(dp) :: p = 1.0_dp
    real(dp) :: q = 0.0_dp
    real(dp) :: med_before = 0.0_dp
    real(dp) :: med_after = 0.0_dp
    real(dp) :: shift = 0.0_dp
    real(dp) :: pct = 0.0_dp
    real(dp) :: noise = 0.0_dp
    real(dp) :: effect = 0.0_dp
    character(len=LABEL_LEN) :: label = ''
    character(len=LABEL_LEN) :: prev_label = ''
  end type change_t

  type :: series_result_t
    character(len=NAME_LEN) :: name = ''
    integer :: npoints = 0
    integer :: analysed = 0
    integer :: offset = 0
    logical :: insufficient = .false.
    type(change_t), allocatable :: changes(:)
  end type series_result_t

  type(config_t) :: cfg
  integer, allocatable :: row_sid(:)
  real(dp), allocatable :: row_val(:)
  character(len=LABEL_LEN), allocatable :: row_lab(:)
  character(len=NAME_LEN), allocatable :: names(:)
  integer, allocatable :: counts(:), starts(:), order(:)
  type(series_result_t), allocatable :: results(:)
  integer :: nrows, nseries, nbad, s, code
  integer :: n_reg, n_imp, n_minor, n_fail

  call parse_args(cfg)
  call load_rows(cfg)
  call group_rows()
  allocate(results(nseries))
  n_reg = 0
  n_imp = 0
  n_minor = 0
  n_fail = 0
  do s = 1, nseries
    call analyse_series(s, results(s))
  end do
  code = EXIT_OK
  if (n_fail > 0) code = EXIT_FINDINGS
  if (cfg%json) then
    call emit_json(code)
  else
    call emit_text(code)
  end if
  call finish(code)

contains

  subroutine finish(c)
    integer, intent(in) :: c
    flush(output_unit)
    flush(error_unit)
    call ieee_set_flag(ieee_all, .false.)
    select case (c)
    case (EXIT_OK)
      stop
    case (EXIT_FINDINGS)
      stop 1, quiet=.true.
    case default
      stop 2, quiet=.true.
    end select
  end subroutine finish

  subroutine die(msg)
    character(len=*), intent(in) :: msg
    write(error_unit, '(A)') TOOL_NAME // ': ' // msg
    call finish(EXIT_USAGE)
  end subroutine die

  subroutine usage()
    write(output_unit, '(A)') 'Usage: ' // TOOL_NAME // ' --input FILE [options]'
    write(output_unit, '(A)') ''
    write(output_unit, '(A)') 'Input is CSV in file order, oldest first. Accepted rows:'
    write(output_unit, '(A)') '  series,label,value    label,value    value'
    write(output_unit, '(A)') ''
    write(output_unit, '(A)') 'Options:'
    write(output_unit, '(A)') '  --input FILE          CSV file, or - for standard input'
    write(output_unit, '(A)') '  --direction D         lower or higher is better (default lower)'
    write(output_unit, '(A)') '  --alpha A             significance level per split (default 0.01)'
    write(output_unit, '(A)') '  --permutations R      permutations per test (default 999)'
    write(output_unit, '(A)') '  --min-segment K       fewest points on each side of a change (default 3)'
    write(output_unit, '(A)') '  --min-rel PCT         smallest relative shift worth reporting, percent (default 2)'
    write(output_unit, '(A)') '  --min-abs X           smallest absolute shift worth reporting (default 0)'
    write(output_unit, '(A)') '  --recent N            only fail on changes that start in the last N points (default 0, all)'
    write(output_unit, '(A)') '  --window N            analyse only the last N points of each series (default 0, all)'
    write(output_unit, '(A)') '  --seed S              seed for the permutation generator (default 1)'
    write(output_unit, '(A)') '  --format F            text or json (default text)'
    write(output_unit, '(A)') '  --fail-on W           regression, any or none (default regression)'
    write(output_unit, '(A)') '  --strict              treat any malformed row as a fatal input error'
    write(output_unit, '(A)') '  --self-test           run the built in checks and exit'
    write(output_unit, '(A)') '  --version             print the version and exit'
    write(output_unit, '(A)') '  --help                print this text and exit'
    write(output_unit, '(A)') ''
    write(output_unit, '(A)') 'Exit codes: 0 clean, 1 failing change point found, 2 usage or input error.'
  end subroutine usage

  subroutine parse_args(c)
    type(config_t), intent(inout) :: c
    character(len=1024) :: arg, val
    integer :: i, n
    integer(i8) :: iv
    real(dp) :: rv
    logical :: ok
    n = command_argument_count()
    if (n == 0) then
      call usage()
      call finish(EXIT_USAGE)
    end if
    i = 1
    do while (i <= n)
      call get_command_argument(i, arg)
      select case (trim(arg))
      case ('--help', '-h')
        call usage()
        call finish(EXIT_OK)
      case ('--version')
        write(output_unit, '(A)') TOOL_NAME // ' ' // TOOL_VERSION
        call finish(EXIT_OK)
      case ('--self-test')
        call self_test()
      case ('--strict')
        c%strict = .true.
      case ('--input', '--direction', '--alpha', '--permutations', '--min-segment', '--min-rel', &
            '--min-abs', '--recent', '--window', '--seed', '--format', '--fail-on')
        if (i == n) call die('option ' // trim(arg) // ' needs a value')
        i = i + 1
        call get_command_argument(i, val)
        select case (trim(arg))
        case ('--input')
          c%input = val
        case ('--direction')
          select case (trim(val))
          case ('lower')
            c%lower_is_better = .true.
          case ('higher')
            c%lower_is_better = .false.
          case default
            call die('--direction must be lower or higher')
          end select
        case ('--alpha')
          call parse_real(val, rv, ok)
          if (.not. ok) call die('--alpha is not a number')
          if (rv <= 0.0_dp .or. rv >= 1.0_dp) call die('--alpha must be between 0 and 1')
          c%alpha = rv
        case ('--permutations')
          call parse_int(val, iv, ok)
          if (.not. ok) call die('--permutations is not an integer')
          if (iv < 19_i8 .or. iv > 1000000_i8) call die('--permutations must be between 19 and 1000000')
          c%permutations = int(iv)
        case ('--min-segment')
          call parse_int(val, iv, ok)
          if (.not. ok) call die('--min-segment is not an integer')
          if (iv < 2_i8 .or. iv > 100000_i8) call die('--min-segment must be at least 2')
          c%min_segment = int(iv)
        case ('--min-rel')
          call parse_real(val, rv, ok)
          if (.not. ok) call die('--min-rel is not a number')
          if (rv < 0.0_dp) call die('--min-rel must not be negative')
          c%min_rel = rv
        case ('--min-abs')
          call parse_real(val, rv, ok)
          if (.not. ok) call die('--min-abs is not a number')
          if (rv < 0.0_dp) call die('--min-abs must not be negative')
          c%min_abs = rv
        case ('--recent')
          call parse_int(val, iv, ok)
          if (.not. ok) call die('--recent is not an integer')
          if (iv < 0_i8 .or. iv > 1000000000_i8) call die('--recent must not be negative')
          c%recent = int(iv)
        case ('--window')
          call parse_int(val, iv, ok)
          if (.not. ok) call die('--window is not an integer')
          if (iv < 0_i8 .or. iv > 1000000000_i8) call die('--window must not be negative')
          c%window = int(iv)
        case ('--seed')
          call parse_int(val, iv, ok)
          if (.not. ok) call die('--seed is not an integer')
          c%seed = iv
        case ('--format')
          select case (trim(val))
          case ('text')
            c%json = .false.
          case ('json')
            c%json = .true.
          case default
            call die('--format must be text or json')
          end select
        case ('--fail-on')
          select case (trim(val))
          case ('regression')
            c%fail_on = FAIL_REGRESSION
          case ('any')
            c%fail_on = FAIL_ANY
          case ('none')
            c%fail_on = FAIL_NONE
          case default
            call die('--fail-on must be regression, any or none')
          end select
        end select
      case default
        call die('unknown option ' // trim(arg) // ', try --help')
      end select
      i = i + 1
    end do
    if (len_trim(c%input) == 0) call die('--input is required')
    if (c%alpha * real(c%permutations + 1, dp) < 1.0_dp - 1.0e-9_dp) then
      call die('--permutations is too small for --alpha: need alpha * (permutations + 1) >= 1, ' // &
               'otherwise no split can ever be significant')
    end if
    if (c%window > 0 .and. c%window < 2 * c%min_segment) then
      call die('--window is smaller than twice --min-segment, nothing could be detected')
    end if
  end subroutine parse_args

  subroutine load_rows(c)
    type(config_t), intent(in) :: c
    character(len=:), allocatable :: line
    character(len=FIELD_LEN) :: fields(MAX_FIELDS)
    character(len=FIELD_LEN) :: fseries, flabel, fvalue
    character(len=NAME_LEN), allocatable :: tmpn(:)
    integer, allocatable :: tmpi(:)
    real(dp), allocatable :: tmpr(:)
    character(len=LABEL_LEN), allocatable :: tmpl(:)
    integer :: unit, ios, lineno, nf, cap, ncap, sid, k, last_sid, datalines
    real(dp) :: v
    logical :: ok, is_stdin, good

    is_stdin = (trim(c%input) == '-')
    if (is_stdin) then
      unit = input_unit
    else
      open(newunit=unit, file=trim(c%input), status='old', action='read', iostat=ios)
      if (ios /= 0) call die('cannot open input file ' // trim(c%input))
    end if

    cap = 1024
    ncap = 16
    allocate(row_sid(cap), row_val(cap), row_lab(cap), names(ncap))
    nrows = 0
    nseries = 0
    nbad = 0
    lineno = 0
    datalines = 0
    last_sid = 0

    do
      call read_line(unit, line, ios)
      if (ios /= 0) exit
      lineno = lineno + 1
      if (lineno == 1 .and. len(line) >= 3) then
        if (line(1:3) == char(239) // char(187) // char(191)) line = line(4:)
      end if
      if (len_trim(line) == 0) cycle
      if (index(adjustl(line), '#') == 1) cycle
      datalines = datalines + 1
      call split_csv(line, fields, nf, good)
      fseries = 'default'
      flabel = ''
      fvalue = ''
      if (nf >= 3) then
        fseries = fields(1)
        flabel = fields(2)
        fvalue = fields(3)
      else if (nf == 2) then
        flabel = fields(1)
        fvalue = fields(2)
      else
        fvalue = fields(1)
      end if
      call parse_real(fvalue, v, ok)
      if (.not. ok .and. datalines == 1 .and. good) then
        if (is_header_word(fvalue)) cycle
      end if
      if (len_trim(fseries) == 0) fseries = 'default'
      if (len_trim(fseries) > NAME_LEN) good = .false.
      if (.not. (ok .and. good)) then
        nbad = nbad + 1
        if (nbad <= MAX_BAD_REPORTED) then
          write(error_unit, '(A)') TOOL_NAME // ': skipping malformed row at line ' // fmt_int(int(lineno, i8))
        end if
        cycle
      end if
      if (len_trim(flabel) == 0) flabel = 'row' // fmt_int(int(lineno, i8))

      sid = 0
      if (last_sid > 0) then
        if (names(last_sid) == fseries(1:NAME_LEN)) sid = last_sid
      end if
      if (sid == 0) then
        do k = 1, nseries
          if (names(k) == fseries(1:NAME_LEN)) then
            sid = k
            exit
          end if
        end do
      end if
      if (sid == 0) then
        if (nseries == ncap) then
          allocate(tmpn(2 * ncap))
          tmpn(1:ncap) = names(1:ncap)
          call move_alloc(tmpn, names)
          ncap = 2 * ncap
        end if
        nseries = nseries + 1
        names(nseries) = fseries(1:NAME_LEN)
        sid = nseries
      end if
      last_sid = sid

      if (nrows == cap) then
        allocate(tmpi(2 * cap), tmpr(2 * cap), tmpl(2 * cap))
        tmpi(1:cap) = row_sid(1:cap)
        tmpr(1:cap) = row_val(1:cap)
        tmpl(1:cap) = row_lab(1:cap)
        call move_alloc(tmpi, row_sid)
        call move_alloc(tmpr, row_val)
        call move_alloc(tmpl, row_lab)
        cap = 2 * cap
      end if
      nrows = nrows + 1
      row_sid(nrows) = sid
      row_val(nrows) = v
      row_lab(nrows) = flabel(1:LABEL_LEN)
    end do
    if (.not. is_stdin) close(unit)

    if (nbad > MAX_BAD_REPORTED) then
      write(error_unit, '(A)') TOOL_NAME // ': ' // fmt_int(int(nbad, i8)) // ' malformed rows in total'
    end if
    if (nbad > 0 .and. c%strict) call die('malformed rows found and --strict is set')
    if (nrows == 0) call die('no usable rows in input')
  end subroutine load_rows

  function is_header_word(s) result(yes)
    character(len=*), intent(in) :: s
    logical :: yes
    integer :: i
    character(len=1) :: ch
    yes = .false.
    if (len_trim(s) == 0) return
    do i = 1, len_trim(s)
      ch = s(i:i)
      if ((ch >= 'a' .and. ch <= 'z') .or. (ch >= 'A' .and. ch <= 'Z')) then
        yes = .true.
        return
      end if
    end do
  end function is_header_word

  subroutine group_rows()
    integer :: i, k
    integer, allocatable :: fill(:)
    allocate(counts(nseries), starts(nseries), fill(nseries), order(nrows))
    counts = 0
    do i = 1, nrows
      counts(row_sid(i)) = counts(row_sid(i)) + 1
    end do
    k = 1
    do i = 1, nseries
      starts(i) = k
      k = k + counts(i)
    end do
    fill = starts
    do i = 1, nrows
      order(fill(row_sid(i))) = i
      fill(row_sid(i)) = fill(row_sid(i)) + 1
    end do
  end subroutine group_rows

  subroutine analyse_series(sid, res)
    integer, intent(in) :: sid
    type(series_result_t), intent(out) :: res
    real(dp), allocatable :: x(:), pv(:), qv(:)
    integer, allocatable :: cp(:)
    integer :: n, na, off, i, k, b0, b1, c0, row
    real(dp) :: base

    n = counts(sid)
    res%name = names(sid)
    res%npoints = n
    off = 0
    if (cfg%window > 0 .and. n > cfg%window) off = n - cfg%window
    na = n - off
    res%analysed = na
    res%offset = off
    allocate(x(na))
    do i = 1, na
      x(i) = row_val(order(starts(sid) + off + i - 1))
    end do
    if (na < 2 * cfg%min_segment) then
      res%insufficient = .true.
      allocate(res%changes(0))
      return
    end if

    call detect(x, cfg%min_segment, cfg%permutations, cfg%alpha, cfg%seed, fnv1a(trim(names(sid))), cp, pv, qv)
    allocate(res%changes(size(cp)))
    do k = 1, size(cp)
      c0 = cp(k)
      if (k == 1) then
        b0 = 1
      else
        b0 = cp(k - 1)
      end if
      if (k == size(cp)) then
        b1 = na
      else
        b1 = cp(k + 1) - 1
      end if
      associate (ch => res%changes(k))
        ch%idx = off + c0
        ch%nbefore = c0 - b0
        ch%nafter = b1 - c0 + 1
        ch%p = pv(k)
        ch%q = qv(k)
        ch%med_before = median(x(b0:c0 - 1))
        ch%med_after = median(x(c0:b1))
        ch%shift = hodges_lehmann(x(b0:c0 - 1), x(c0:b1))
        base = abs(ch%med_before)
        ch%has_pct = base > 0.0_dp
        if (ch%has_pct) ch%pct = 100.0_dp * ch%shift / base
        ch%noise = scaled_mad(x(b0:c0 - 1))
        if (.not. (ch%noise > 0.0_dp)) ch%noise = scaled_mad(x(c0:b1))
        ch%has_effect = ch%noise > 0.0_dp
        if (ch%has_effect) ch%effect = ch%shift / ch%noise
        row = order(starts(sid) + off + c0 - 1)
        ch%label = row_lab(row)
        row = order(starts(sid) + off + c0 - 2)
        ch%prev_label = row_lab(row)

        ch%kind = KIND_MINOR
        if (magnitude_ok(ch)) then
          if ((ch%shift > 0.0_dp) .eqv. cfg%lower_is_better) then
            ch%kind = KIND_REGRESSION
          else
            ch%kind = KIND_IMPROVEMENT
          end if
        end if
        ch%in_recent = .true.
        if (cfg%recent > 0) ch%in_recent = ch%idx > n - cfg%recent
        ch%failing = .false.
        if (ch%in_recent) then
          select case (cfg%fail_on)
          case (FAIL_REGRESSION)
            ch%failing = ch%kind == KIND_REGRESSION
          case (FAIL_ANY)
            ch%failing = ch%kind /= KIND_MINOR
          case default
            ch%failing = .false.
          end select
        end if
        select case (ch%kind)
        case (KIND_REGRESSION)
          n_reg = n_reg + 1
        case (KIND_IMPROVEMENT)
          n_imp = n_imp + 1
        case default
          n_minor = n_minor + 1
        end select
        if (ch%failing) n_fail = n_fail + 1
      end associate
    end do
  end subroutine analyse_series

  function magnitude_ok(ch) result(ok)
    type(change_t), intent(in) :: ch
    logical :: ok
    ok = .false.
    if (ch%shift == 0.0_dp) return
    if (abs(ch%shift) < cfg%min_abs) return
    if (ch%has_pct) then
      if (abs(ch%pct) < cfg%min_rel) return
    end if
    ok = .true.
  end function magnitude_ok

  function kind_name(k) result(r)
    integer, intent(in) :: k
    character(len=:), allocatable :: r
    select case (k)
    case (KIND_REGRESSION)
      r = 'regression'
    case (KIND_IMPROVEMENT)
      r = 'improvement'
    case default
      r = 'minor'
    end select
  end function kind_name

  function upper(s) result(r)
    character(len=*), intent(in) :: s
    character(len=len(s)) :: r
    integer :: i
    r = s
    do i = 1, len(s)
      if (s(i:i) >= 'a' .and. s(i:i) <= 'z') r(i:i) = achar(iachar(s(i:i)) - 32)
    end do
  end function upper

  subroutine emit_text(c)
    integer, intent(in) :: c
    integer :: si, k
    character(len=:), allocatable :: line
    do si = 1, nseries
      associate (r => results(si))
        line = 'series ' // trim(r%name) // ': ' // fmt_int(int(r%npoints, i8)) // ' points'
        if (r%analysed /= r%npoints) line = line // ' (last ' // fmt_int(int(r%analysed, i8)) // ' analysed)'
        if (r%insufficient) then
          line = line // ', too few to test, need at least ' // fmt_int(int(2 * cfg%min_segment, i8))
        else if (size(r%changes) == 0) then
          line = line // ', no change points'
        else
          line = line // ', ' // fmt_int(int(size(r%changes), i8)) // ' change point'
          if (size(r%changes) > 1) line = line // 's'
        end if
        write(output_unit, '(A)') line
        do k = 1, size(r%changes)
          associate (ch => r%changes(k))
            line = '  ' // upper(kind_name(ch%kind))
            if (ch%failing) line = line // ' [FAIL]'
            line = line // '  #' // fmt_int(int(ch%idx, i8)) // ' ' // trim(ch%label) // &
                   ' (last before: ' // trim(ch%prev_label) // ')'
            line = line // '  ' // fmt_sig(ch%med_before, 6) // ' -> ' // fmt_sig(ch%med_after, 6)
            if (ch%has_pct) then
              line = line // '  ' // fmt_signed(ch%pct, 4) // '%'
            else
              line = line // '  n/a%'
            end if
            line = line // '  shift ' // fmt_signed(ch%shift, 6)
            if (ch%has_effect) line = line // '  ' // fmt_sig(abs(ch%effect), 3) // 'x noise'
            line = line // '  p=' // fmt_fixed(ch%p, 4)
            line = line // '  [' // fmt_int(int(ch%nbefore, i8)) // ' before, ' // &
                   fmt_int(int(ch%nafter, i8)) // ' after]'
            if (.not. ch%in_recent) line = line // '  outside recent window'
            write(output_unit, '(A)') line
          end associate
        end do
      end associate
    end do
    write(output_unit, '(A)') 'blind tail: a change that starts in the last ' // &
      fmt_int(int(cfg%min_segment - 1, i8)) // ' point(s) of a series cannot be judged yet'
    if (nbad > 0) write(output_unit, '(A)') 'skipped rows: ' // fmt_int(int(nbad, i8))
    line = 'summary: ' // fmt_int(int(nseries, i8)) // ' series, ' // fmt_int(int(n_reg, i8)) // &
           ' regression(s), ' // fmt_int(int(n_imp, i8)) // ' improvement(s), ' // &
           fmt_int(int(n_minor, i8)) // ' minor, ' // fmt_int(int(n_fail, i8)) // ' failing'
    write(output_unit, '(A)') line
    if (c == EXIT_OK) then
      write(output_unit, '(A)') 'result: PASS'
    else
      write(output_unit, '(A)') 'result: FAIL'
    end if
  end subroutine emit_text

  function jbool(b) result(r)
    logical, intent(in) :: b
    character(len=:), allocatable :: r
    if (b) then
      r = 'true'
    else
      r = 'false'
    end if
  end function jbool

  subroutine emit_json(c)
    integer, intent(in) :: c
    integer :: si, k
    character(len=:), allocatable :: line, sep
    write(output_unit, '(A)') '{'
    write(output_unit, '(A)') '  "tool": "' // TOOL_NAME // '",'
    write(output_unit, '(A)') '  "version": "' // TOOL_VERSION // '",'
    line = '  "config": {"direction": "'
    if (cfg%lower_is_better) then
      line = line // 'lower'
    else
      line = line // 'higher'
    end if
    line = line // '", "alpha": ' // fmt_sig(cfg%alpha, 12) // &
           ', "permutations": ' // fmt_int(int(cfg%permutations, i8)) // &
           ', "min_segment": ' // fmt_int(int(cfg%min_segment, i8)) // &
           ', "min_rel_percent": ' // fmt_sig(cfg%min_rel, 12) // &
           ', "min_abs": ' // fmt_sig(cfg%min_abs, 12) // &
           ', "recent": ' // fmt_int(int(cfg%recent, i8)) // &
           ', "window": ' // fmt_int(int(cfg%window, i8)) // &
           ', "seed": ' // fmt_int(cfg%seed) // '},'
    write(output_unit, '(A)') line
    write(output_unit, '(A)') '  "blind_tail_points": ' // fmt_int(int(cfg%min_segment - 1, i8)) // ','
    write(output_unit, '(A)') '  "skipped_rows": ' // fmt_int(int(nbad, i8)) // ','
    write(output_unit, '(A)') '  "series": ['
    do si = 1, nseries
      associate (r => results(si))
        write(output_unit, '(A)') '    {'
        write(output_unit, '(A)') '      "name": "' // json_escape(trim(r%name)) // '",'
        write(output_unit, '(A)') '      "points": ' // fmt_int(int(r%npoints, i8)) // ','
        write(output_unit, '(A)') '      "analysed": ' // fmt_int(int(r%analysed, i8)) // ','
        if (r%insufficient) then
          write(output_unit, '(A)') '      "status": "insufficient",'
        else
          write(output_unit, '(A)') '      "status": "ok",'
        end if
        if (size(r%changes) == 0) then
          write(output_unit, '(A)') '      "change_points": []'
        else
          write(output_unit, '(A)') '      "change_points": ['
          do k = 1, size(r%changes)
            associate (ch => r%changes(k))
              sep = ','
              if (k == size(r%changes)) sep = ''
              line = '        {"index": ' // fmt_int(int(ch%idx, i8)) // &
                     ', "label": "' // json_escape(trim(ch%label)) // '"' // &
                     ', "previous_label": "' // json_escape(trim(ch%prev_label)) // '"' // &
                     ', "kind": "' // kind_name(ch%kind) // '"' // &
                     ', "failing": ' // jbool(ch%failing) // &
                     ', "in_recent_window": ' // jbool(ch%in_recent) // &
                     ', "median_before": ' // fmt_sig(ch%med_before, 12) // &
                     ', "median_after": ' // fmt_sig(ch%med_after, 12) // &
                     ', "shift": ' // fmt_sig(ch%shift, 12)
              if (ch%has_pct) then
                line = line // ', "percent": ' // fmt_sig(ch%pct, 12)
              else
                line = line // ', "percent": null'
              end if
              if (ch%has_effect) then
                line = line // ', "noise": ' // fmt_sig(ch%noise, 12) // ', "effect": ' // fmt_sig(ch%effect, 12)
              else
                line = line // ', "noise": 0, "effect": null'
              end if
              line = line // ', "p_value": ' // fmt_sig(ch%p, 12) // &
                     ', "energy": ' // fmt_sig(ch%q, 12) // &
                     ', "points_before": ' // fmt_int(int(ch%nbefore, i8)) // &
                     ', "points_after": ' // fmt_int(int(ch%nafter, i8)) // '}' // sep
              write(output_unit, '(A)') line
            end associate
          end do
          write(output_unit, '(A)') '      ]'
        end if
        if (si == nseries) then
          write(output_unit, '(A)') '    }'
        else
          write(output_unit, '(A)') '    },'
        end if
      end associate
    end do
    write(output_unit, '(A)') '  ],'
    write(output_unit, '(A)') '  "summary": {"series": ' // fmt_int(int(nseries, i8)) // &
      ', "regressions": ' // fmt_int(int(n_reg, i8)) // &
      ', "improvements": ' // fmt_int(int(n_imp, i8)) // &
      ', "minor": ' // fmt_int(int(n_minor, i8)) // &
      ', "failing": ' // fmt_int(int(n_fail, i8)) // '},'
    write(output_unit, '(A)') '  "exit_code": ' // fmt_int(int(c, i8))
    write(output_unit, '(A)') '}'
  end subroutine emit_json

  subroutine check(cond, name, failures)
    logical, intent(in) :: cond
    character(len=*), intent(in) :: name
    integer, intent(inout) :: failures
    if (cond) then
      write(output_unit, '(A)') 'ok    ' // name
    else
      write(output_unit, '(A)') 'FAIL  ' // name
      failures = failures + 1
    end if
  end subroutine check

  subroutine self_test()
    integer :: failures, i, t, tb, nf
    type(rng_t) :: g
    type(segment_t) :: sg
    real(dp), allocatable :: x(:), pv(:), qv(:), pv2(:), qv2(:), fs(:)
    integer, allocatable :: cp(:), cp2(:), fc(:)
    character(len=FIELD_LEN) :: fields(MAX_FIELDS)
    real(dp) :: q, worst, v
    logical :: ok, ok2
    integer(i8), parameter :: KEY = 77_i8

    failures = 0

    call rng_seed(g, 11_i8, 2_i8, 3_i8, 4_i8)
    allocate(x(40), fc(41), fs(41))
    do i = 1, 40
      x(i) = real(nint(10.0_dp * rng_gauss(g)), dp) / 4.0_dp
    end do
    call prepare_segment(x, sg)
    worst = 0.0_dp
    do t = 2, 38
      call scan_split(sg, sg%rk, t, t, fc, fs, q, tb)
      worst = max(worst, abs(q - brute_force_q(x, t)))
    end do
    call check(worst < 1.0e-9_dp, 'fenwick scan matches brute force energy statistic with ties', failures)
    deallocate(x)

    allocate(x(120))
    do i = 1, 120
      x(i) = 100.0_dp + rng_gauss(g)
      if (i > 60) x(i) = x(i) + 10.0_dp
    end do
    call detect(x, 3, 999, 0.01_dp, 1_i8, KEY, cp, pv, qv)
    ok = size(cp) == 1
    if (ok) ok = abs(cp(1) - 61) <= 1
    call check(ok, 'single step is found at the right index', failures)
    call detect(x, 3, 999, 0.01_dp, 1_i8, KEY, cp2, pv2, qv2)
    ok = size(cp2) == size(cp)
    if (ok) ok = all(cp2 == cp) .and. all(pv2 == pv)
    call check(ok, 'same seed gives identical change points and p values', failures)

    x = 42.0_dp
    call detect(x, 3, 999, 0.01_dp, 1_i8, KEY, cp, pv, qv)
    call check(size(cp) == 0, 'constant series has no change points', failures)
    deallocate(x)

    allocate(x(300))
    do i = 1, 300
      x(i) = 250.0_dp + 5.0_dp * rng_gauss(g)
    end do
    call detect(x, 3, 999, 0.01_dp, 1_i8, KEY, cp, pv, qv)
    call check(size(cp) == 0, 'stationary noise has no change points', failures)

    x(150) = 2500.0_dp
    call detect(x, 3, 999, 0.01_dp, 1_i8, KEY, cp, pv, qv)
    call check(size(cp) == 0, 'one isolated spike is not a change point', failures)
    deallocate(x)

    allocate(x(180))
    do i = 1, 180
      x(i) = 100.0_dp + rng_gauss(g)
      if (i > 60) x(i) = x(i) + 10.0_dp
      if (i > 120) x(i) = x(i) - 25.0_dp
    end do
    call detect(x, 3, 999, 0.01_dp, 1_i8, KEY, cp, pv, qv)
    ok = size(cp) >= 2
    if (ok) ok = any(abs(cp - 61) <= 1) .and. any(abs(cp - 121) <= 1)
    call check(ok, 'two steps are both found', failures)
    deallocate(x)

    allocate(x(80))
    do i = 1, 80
      x(i) = 1.0e12_dp + 0.01_dp * rng_gauss(g)
      if (i > 50) x(i) = x(i) + 0.2_dp
    end do
    call detect(x, 3, 999, 0.01_dp, 1_i8, KEY, cp, pv, qv)
    ok = size(cp) == 1
    if (ok) ok = abs(cp(1) - 51) <= 1
    call check(ok, 'small step on a huge offset survives centring', failures)
    deallocate(x)

    allocate(x(5))
    x = [1.0_dp, 2.0_dp, 3.0_dp, 4.0_dp, 5.0_dp]
    call detect(x, 3, 999, 0.01_dp, 1_i8, KEY, cp, pv, qv)
    call check(size(cp) == 0, 'series shorter than two segments is left alone', failures)
    deallocate(x)

    call check(abs(hodges_lehmann([1.0_dp, 2.0_dp, 3.0_dp], [11.0_dp, 12.0_dp, 13.0_dp]) - 10.0_dp) < 1.0e-12_dp, &
               'hodges lehmann shift', failures)
    call check(abs(median([5.0_dp, 1.0_dp, 3.0_dp, 2.0_dp]) - 2.5_dp) < 1.0e-12_dp, 'median of even count', failures)

    call parse_real('1e3', v, ok)
    call parse_real('-.5', v, ok2)
    ok = ok .and. ok2 .and. abs(v + 0.5_dp) < 1.0e-15_dp
    call parse_real('1-2', v, ok2)
    ok = ok .and. .not. ok2
    call parse_real('nan', v, ok2)
    ok = ok .and. .not. ok2
    call parse_real('1e', v, ok2)
    ok = ok .and. .not. ok2
    call parse_real('', v, ok2)
    ok = ok .and. .not. ok2
    call parse_real('3*2', v, ok2)
    ok = ok .and. .not. ok2
    call parse_real('1e999', v, ok2)
    ok = ok .and. .not. ok2
    call check(ok, 'number parser accepts plain decimals and rejects the rest', failures)

    call split_csv('"a,b", x ,"q""r"', fields, nf, ok)
    ok = ok .and. nf == 3
    if (ok) ok = trim(fields(1)) == 'a,b' .and. trim(fields(2)) == 'x' .and. trim(fields(3)) == 'q"r'
    call check(ok, 'csv splitter handles quotes and escaped quotes', failures)
    call split_csv('"open,1', fields, nf, ok)
    call check(.not. ok, 'csv splitter rejects an unterminated quote', failures)

    call check(fmt_sig(0.5_dp, 6) == '0.5' .and. fmt_sig(-0.25_dp, 6) == '-0.25' .and. &
               fmt_sig(412.0_dp, 6) == '412' .and. fmt_fixed(0.001_dp, 4) == '0.0010', &
               'number formatting keeps a leading zero', failures)
    call check(json_escape('a"b\c' // achar(9)) == 'a\"b\\c\u0009', 'json escaping', failures)

    if (failures == 0) then
      write(output_unit, '(A)') 'self test passed'
      call finish(EXIT_OK)
    else
      write(output_unit, '(A)') 'self test failed: ' // fmt_int(int(failures, i8))
      call finish(EXIT_FINDINGS)
    end if
  end subroutine self_test

end program BenchmarkChangepointDetector
