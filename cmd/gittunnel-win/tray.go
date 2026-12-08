//go:build windows

package main

import (
	"bytes"
	"encoding/binary"
	"image"
	"image/color"
	"image/png"
	"math"
	"runtime"
	"sync"
	"syscall"
	"unsafe"
)

const (
	wmDestroy         = 0x0002
	wmCommand         = 0x0111
	wmQueryEndSession = 0x0011
	wmEndSession      = 0x0016
	wmApp             = 0x8000
	wmTrayCallback    = wmApp + 1
	wmUpdateTray      = wmApp + 2

	wmLButtonUp     = 0x0202
	wmLButtonDblClk = 0x0203
	wmRButtonUp     = 0x0205

	nimAdd    = 0x00000000
	nimModify = 0x00000001
	nimDelete = 0x00000002

	nifMessage = 0x00000001
	nifIcon    = 0x00000002
	nifTip     = 0x00000004

	mfString    = 0x00000000
	mfSeparator = 0x00000800
	mfChecked   = 0x00000008
	mfUnchecked = 0x00000000

	tpmRightButton = 0x0002
	tpmBottomAlign = 0x0020

	cmdOpenWindow  = 1001
	cmdToggleVPN   = 1002
	cmdToggleProxy = 1003
	cmdExit        = 1004
)

var (
	user32                     = syscall.NewLazyDLL("user32.dll")
	shell32                    = syscall.NewLazyDLL("shell32.dll")
	kernel32                   = syscall.NewLazyDLL("kernel32.dll")
	procRegisterClassExW       = user32.NewProc("RegisterClassExW")
	procCreateWindowExW        = user32.NewProc("CreateWindowExW")
	procDefWindowProcW         = user32.NewProc("DefWindowProcW")
	procGetMessageW            = user32.NewProc("GetMessageW")
	procTranslateMessage       = user32.NewProc("TranslateMessage")
	procDispatchMessageW       = user32.NewProc("DispatchMessageW")
	procPostMessageW           = user32.NewProc("PostMessageW")
	procPostQuitMessage        = user32.NewProc("PostQuitMessage")
	procDestroyWindow          = user32.NewProc("DestroyWindow")
	procCreatePopupMenu        = user32.NewProc("CreatePopupMenu")
	procAppendMenuW            = user32.NewProc("AppendMenuW")
	procDestroyMenu            = user32.NewProc("DestroyMenu")
	procTrackPopupMenu         = user32.NewProc("TrackPopupMenu")
	procSetForegroundWindow    = user32.NewProc("SetForegroundWindow")
	procGetCursorPos           = user32.NewProc("GetCursorPos")
	procCreateIconFromResEx    = user32.NewProc("CreateIconFromResourceEx")
	procDestroyIcon            = user32.NewProc("DestroyIcon")
	procShellNotifyIconW       = shell32.NewProc("Shell_NotifyIconW")
	procGetModuleHandleW       = kernel32.NewProc("GetModuleHandleW")
	procCreateMutexW           = kernel32.NewProc("CreateMutexW")
)

type wndClassExW struct {
	cbSize        uint32
	style         uint32
	lpfnWndProc   uintptr
	cbClsExtra    int32
	cbWndExtra    int32
	hInstance     uintptr
	hIcon         uintptr
	hCursor       uintptr
	hbrBackground uintptr
	lpszMenuName  *uint16
	lpszClassName *uint16
	hIconSm       uintptr
}

type point struct {
	x, y int32
}

type msgStruct struct {
	hwnd    uintptr
	message uint32
	wParam  uintptr
	lParam  uintptr
	time    uint32
	pt      point
}

type notifyIconDataW struct {
	cbSize           uint32
	hWnd             uintptr
	uID              uint32
	uFlags           uint32
	uCallbackMessage uint32
	hIcon            uintptr
	szTip            [128]uint16
	dwState          uint32
	dwStateMask      uint32
	szInfo           [256]uint16
	uVersion         uint32
	szInfoTitle      [64]uint16
	dwInfoFlags      uint32
	guidItem         [16]byte
	hBalloonIcon     uintptr
}

type TrayApp struct {
	mu           sync.Mutex
	hwnd         uintptr
	connected    bool
	connecting   bool
	hasError     bool
	proxyEnabled bool
	tooltip      string

	iconOff  uintptr
	iconConn uintptr
	iconOn   uintptr
	iconErr  uintptr

	onOpen        func()
	onToggleVPN   func()
	onToggleProxy func()
	onExit        func()
}

var globalTray *TrayApp

func NewTrayApp(onOpen, onToggleVPN, onToggleProxy, onExit func()) *TrayApp {
	t := &TrayApp{
		tooltip:       "GitTunnel V2 — Отключён",
		onOpen:        onOpen,
		onToggleVPN:   onToggleVPN,
		onToggleProxy: onToggleProxy,
		onExit:        onExit,
	}
	t.iconOff = makeCircleIcon(color.RGBA{R: 120, G: 132, B: 150, A: 255})
	t.iconConn = makeCircleIcon(color.RGBA{R: 245, G: 185, B: 45, A: 255})
	t.iconOn = makeCircleIcon(color.RGBA{R: 34, G: 211, B: 130, A: 255})
	t.iconErr = makeCircleIcon(color.RGBA{R: 244, G: 67, B: 84, A: 255})
	globalTray = t
	return t
}

func (t *TrayApp) UpdateState(connected, connecting, hasError, proxyEnabled bool, tooltip string) {
	t.mu.Lock()
	t.connected = connected
	t.connecting = connecting
	t.hasError = hasError
	t.proxyEnabled = proxyEnabled
	t.tooltip = tooltip
	hwnd := t.hwnd
	t.mu.Unlock()
	if hwnd != 0 {
		_, _, _ = procPostMessageW.Call(hwnd, wmUpdateTray, 0, 0)
	}
}

func (t *TrayApp) Quit() {
	t.mu.Lock()
	hwnd := t.hwnd
	t.mu.Unlock()
	if hwnd != 0 {
		_, _, _ = procPostMessageW.Call(hwnd, wmDestroy, 0, 0)
	}
}

func (t *TrayApp) Run() {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	hInst, _, _ := procGetModuleHandleW.Call(0)
	className, _ := syscall.UTF16PtrFromString("GitTunnelV2TrayClass")
	winTitle, _ := syscall.UTF16PtrFromString("GitTunnel V2")

	wc := wndClassExW{
		cbSize:        uint32(unsafe.Sizeof(wndClassExW{})),
		lpfnWndProc:   syscall.NewCallback(trayWndProc),
		hInstance:     hInst,
		lpszClassName: className,
	}
	_, _, _ = procRegisterClassExW.Call(uintptr(unsafe.Pointer(&wc)))

	hwnd, _, _ := procCreateWindowExW.Call(
		0,
		uintptr(unsafe.Pointer(className)),
		uintptr(unsafe.Pointer(winTitle)),
		0, 0, 0, 0, 0, 0, 0, hInst, 0,
	)

	t.mu.Lock()
	t.hwnd = hwnd
	t.mu.Unlock()

	t.setTrayIcon(nimAdd)

	var m msgStruct
	for {
		ret, _, _ := procGetMessageW.Call(uintptr(unsafe.Pointer(&m)), 0, 0, 0)
		if int32(ret) <= 0 {
			break
		}
		_, _, _ = procTranslateMessage.Call(uintptr(unsafe.Pointer(&m)))
		_, _, _ = procDispatchMessageW.Call(uintptr(unsafe.Pointer(&m)))
	}

	t.removeTrayIcon()
	if t.iconOff != 0 {
		_, _, _ = procDestroyIcon.Call(t.iconOff)
	}
	if t.iconConn != 0 {
		_, _, _ = procDestroyIcon.Call(t.iconConn)
	}
	if t.iconOn != 0 {
		_, _, _ = procDestroyIcon.Call(t.iconOn)
	}
	if t.iconErr != 0 {
		_, _, _ = procDestroyIcon.Call(t.iconErr)
	}
}

func (t *TrayApp) currentIcon() uintptr {
	switch {
	case t.connected:
		return t.iconOn
	case t.connecting:
		return t.iconConn
	case t.hasError:
		return t.iconErr
	default:
		return t.iconOff
	}
}

func (t *TrayApp) setTrayIcon(action uintptr) {
	t.mu.Lock()
	hwnd := t.hwnd
	icon := t.currentIcon()
	tip := t.tooltip
	t.mu.Unlock()

	var nid notifyIconDataW
	nid.cbSize = uint32(unsafe.Sizeof(nid))
	nid.hWnd = hwnd
	nid.uID = 1
	nid.uFlags = nifMessage | nifIcon | nifTip
	nid.uCallbackMessage = wmTrayCallback
	nid.hIcon = icon
	if u16, err := syscall.UTF16FromString(tip); err == nil {
		copy(nid.szTip[:len(nid.szTip)-1], u16)
	}
	_, _, _ = procShellNotifyIconW.Call(action, uintptr(unsafe.Pointer(&nid)))
}

func (t *TrayApp) removeTrayIcon() {
	t.mu.Lock()
	hwnd := t.hwnd
	t.mu.Unlock()
	if hwnd == 0 {
		return
	}
	var nid notifyIconDataW
	nid.cbSize = uint32(unsafe.Sizeof(nid))
	nid.hWnd = hwnd
	nid.uID = 1
	_, _, _ = procShellNotifyIconW.Call(nimDelete, uintptr(unsafe.Pointer(&nid)))
}

func (t *TrayApp) showMenu(hwnd uintptr) {
	hMenu, _, _ := procCreatePopupMenu.Call()
	if hMenu == 0 {
		return
	}
	defer procDestroyMenu.Call(hMenu)

	t.mu.Lock()
	connected := t.connected
	connecting := t.connecting
	proxyOn := t.proxyEnabled
	t.mu.Unlock()

	toggleLabel := "Подключить туннель"
	if connected || connecting {
		toggleLabel = "Отключить туннель"
	}
	proxyFlag := uintptr(mfString | mfUnchecked)
	if proxyOn {
		proxyFlag = mfString | mfChecked
	}

	appendItem := func(flags, id uintptr, text string) {
		p, _ := syscall.UTF16PtrFromString(text)
		_, _, _ = procAppendMenuW.Call(hMenu, flags, id, uintptr(unsafe.Pointer(p)))
	}

	appendItem(mfString, cmdOpenWindow, "Открыть панель управления")
	_, _, _ = procAppendMenuW.Call(hMenu, mfSeparator, 0, 0)
	appendItem(mfString, cmdToggleVPN, toggleLabel)
	appendItem(proxyFlag, cmdToggleProxy, "Системный прокси Windows")
	_, _, _ = procAppendMenuW.Call(hMenu, mfSeparator, 0, 0)
	appendItem(mfString, cmdExit, "Выход")

	var pt point
	_, _, _ = procGetCursorPos.Call(uintptr(unsafe.Pointer(&pt)))
	_, _, _ = procSetForegroundWindow.Call(hwnd)
	_, _, _ = procTrackPopupMenu.Call(hMenu, tpmRightButton|tpmBottomAlign, uintptr(pt.x), uintptr(pt.y), 0, hwnd, 0)
}

func trayWndProc(hwnd uintptr, msg uint32, wParam, lParam uintptr) uintptr {
	t := globalTray
	switch msg {
	case wmTrayCallback:
		switch uint32(lParam) {
		case wmLButtonUp, wmLButtonDblClk:
			if t != nil && t.onOpen != nil {
				go t.onOpen()
			}
		case wmRButtonUp:
			if t != nil {
				t.showMenu(hwnd)
			}
		}
		return 0

	case wmUpdateTray:
		if t != nil {
			t.setTrayIcon(nimModify)
		}
		return 0

	case wmCommand:
		if t != nil {
			switch uint32(wParam & 0xffff) {
			case cmdOpenWindow:
				if t.onOpen != nil {
					go t.onOpen()
				}
			case cmdToggleVPN:
				if t.onToggleVPN != nil {
					go t.onToggleVPN()
				}
			case cmdToggleProxy:
				if t.onToggleProxy != nil {
					go t.onToggleProxy()
				}
			case cmdExit:
				if t.onExit != nil {
					go t.onExit()
				}
			}
		}
		return 0

	case wmQueryEndSession:
		if t != nil && t.onExit != nil {
			t.onExit()
		}
		return 1

	case wmEndSession:
		if wParam != 0 && t != nil && t.onExit != nil {
			t.onExit()
		}
		return 0

	case wmDestroy:
		_, _, _ = procPostQuitMessage.Call(0)
		return 0
	}

	ret, _, _ := procDefWindowProcW.Call(hwnd, uintptr(msg), wParam, lParam)
	return ret
}

// makeCircleIcon draws a crisp anti-aliased 32x32 PNG-backed Win32 HICON in memory.
func makeCircleIcon(fill color.RGBA) uintptr {
	const sz = 32
	img := image.NewNRGBA(image.Rect(0, 0, sz, sz))
	cx, cy := float64(sz-1)/2.0, float64(sz-1)/2.0
	outerR := 14.5
	innerR := 11.2
	bg := color.NRGBA{R: 18, G: 24, B: 38, A: 255}

	for y := 0; y < sz; y++ {
		for x := 0; x < sz; x++ {
			dx := float64(x) - cx
			dy := float64(y) - cy
			d := math.Hypot(dx, dy)
			if d <= innerR {
				img.SetNRGBA(x, y, color.NRGBA{R: fill.R, G: fill.G, B: fill.B, A: 255})
			} else if d <= outerR {
				// Smooth dark ring border
				alpha := uint8(255)
				if d > outerR-1.2 {
					alpha = uint8(math.Max(0, math.Min(255, (outerR-d)/1.2*255)))
				}
				img.SetNRGBA(x, y, color.NRGBA{R: bg.R, G: bg.G, B: bg.B, A: alpha})
			}
		}
	}

	// Draw a white "G" / bolt inner highlight dot for polish
	for y := 12; y <= 19; y++ {
		for x := 12; x <= 19; x++ {
			d := math.Hypot(float64(x)-cx, float64(y)-cy)
			if d <= 3.6 {
				img.SetNRGBA(x, y, color.NRGBA{R: 255, G: 255, B: 255, A: 230})
			}
		}
	}

	var pngBuf bytes.Buffer
	_ = png.Encode(&pngBuf, img)
	data := pngBuf.Bytes()
	if len(data) == 0 {
		return 0
	}
	// CreateIconFromResourceEx accepts raw PNG data directly since Windows Vista!
	hIcon, _, _ := procCreateIconFromResEx.Call(
		uintptr(unsafe.Pointer(&data[0])),
		uintptr(len(data)),
		1,
		0x00030000,
		sz, sz, 0,
	)
	_ = binary.LittleEndian // keep import if needed
	return hIcon
}
