//! ESP32-S3-EYE camera reception. Sensor setup over SCCB is not included.
#![no_std]
#![no_main]

use embassy_futures::block_on;
use esp_backtrace as _;
use esp_hal::{
    dma::DmaDescriptor,
    lcd_cam::{
        LcdCam,
        cam::{Camera, Config, EofMode},
    },
    time::Rate,
};
use esp_hal_packet_buf::{DmaRxPacketBuf, DmaRxPacketBufState};
use esp_println::println;

esp_bootloader_esp_idf::esp_app_desc!();

const CHUNK: usize = 4032;
const CHUNKS: usize = 24;

#[repr(C, align(64))]
struct Memory([u8; CHUNK * CHUNKS]);

#[esp_hal::main]
fn main() -> ! {
    let p = esp_hal::init(esp_hal::Config::default());

    static mut STATE: DmaRxPacketBufState = DmaRxPacketBufState::new();
    static mut DESCRIPTORS: [DmaDescriptor; CHUNKS] = [DmaDescriptor::EMPTY; CHUNKS];
    static mut MEMORY: Memory = Memory([0; CHUNK * CHUNKS]);
    // SAFETY: `main` runs once.
    let buffer = unsafe {
        DmaRxPacketBuf::new(
            &mut *core::ptr::addr_of_mut!(STATE),
            &mut *core::ptr::addr_of_mut!(DESCRIPTORS),
            &mut (*core::ptr::addr_of_mut!(MEMORY)).0,
            CHUNK,
        )
    }
    .unwrap();

    let config = Config::default()
        .with_frequency(Rate::from_mhz(20))
        .with_eof_mode(EofMode::VsyncSignal);
    let camera = Camera::new(LcdCam::new(p.LCD_CAM).cam, p.DMA_CH0, config)
        .unwrap()
        .with_master_clock(p.GPIO15)
        .with_pixel_clock(p.GPIO13)
        .with_vsync(p.GPIO6)
        .with_h_enable(p.GPIO7)
        .with_data0(p.GPIO11)
        .with_data1(p.GPIO9)
        .with_data2(p.GPIO8)
        .with_data3(p.GPIO10)
        .with_data4(p.GPIO12)
        .with_data5(p.GPIO18)
        .with_data6(p.GPIO17)
        .with_data7(p.GPIO16)
        .into_async();

    let mut transfer = camera.receive(buffer).map_err(|e| e.0).unwrap();
    loop {
        let status = block_on(transfer.wait_for_dma_eof());
        while let Some(packet) = transfer.try_take() {
            println!("packet: {} bytes", packet.len());
        }
        if status.is_err() {
            break;
        }
    }
    println!("reception stopped");
    loop {
        core::hint::spin_loop();
    }
}
