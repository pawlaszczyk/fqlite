package fqlite.base;

import fqlite.util.SVGLoader;

import java.awt.AWTException;
import java.awt.SystemTray;
import java.awt.Taskbar;
import java.awt.TrayIcon;
import java.io.*;
import java.net.URL;
import java.nio.file.*;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import javax.swing.*;

import fqlite.descriptor.TableDescriptor;
import fqlite.export.SQLiteDatabaseCreator;
import fqlite.importer.EtsiXmlImportDialog;
import fqlite.sqlcipher.*;
import fqlite.timemap.LocationWindow;
import fqlite.erm.MermaidHTMLGenerator;
import fqlite.erm.SchemaRetriever;
import fqlite.erm.SchemaToMermaidConverter;
import fqlite.fts.SearchDialog;
import fqlite.location.GPSParser;
import fqlite.location.GeoCoordinate;
import fqlite.nodeql.NodeQlBuilderWindow;
import fqlite.rag.*;
import fqlite.sql.DBManager;
import fqlite.sql.InMemoryDatabase;
import fqlite.sql.QueryableDatabase;
import fqlite.sql.ReadOnlySqliteDatabase;
import fqlite.types.*;
import fqlite.ui.*;
import fqlite.hex.HexViewManager;
import fqlite.viewer.parser.FormatDetector;
import fqlite.viewer.ui.BinViewer;
import fqlite.viewer.util.HexDump;
import javafx.animation.PauseTransition;
import javafx.application.HostServices;
import javafx.geometry.Orientation;
import javafx.scene.CacheHint;
import javafx.scene.control.*;
import javafx.scene.layout.*;
import javafx.scene.text.*;
import fqlite.log.AppLog;
import fqlite.sql.SQLWindow;
import fqlite.util.Auxiliary;
import fqlite.util.BinaryFormatDetector;
import javafx.animation.Animation;
import javafx.animation.FadeTransition;
import javafx.application.Application;
import javafx.application.Platform;
import javafx.beans.property.SimpleStringProperty;
import javafx.beans.value.ChangeListener;
import javafx.beans.value.ObservableValue;
import javafx.collections.FXCollections;
import javafx.collections.ListChangeListener;
import javafx.collections.ObservableList;
import javafx.collections.transformation.FilteredList;
import javafx.collections.transformation.SortedList;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.Scene;
import javafx.scene.control.Alert.AlertType;
import javafx.scene.control.TableColumn.CellDataFeatures;
import javafx.scene.image.Image;
import javafx.scene.image.ImageView;
import javafx.scene.input.ClipboardContent;
import javafx.scene.input.Dragboard;
import javafx.scene.input.KeyCode;
import javafx.scene.input.KeyCodeCombination;
import javafx.scene.input.KeyCombination;
import javafx.scene.input.MouseButton;
import javafx.scene.input.TransferMode;
import javafx.scene.paint.Color;
import javafx.stage.FileChooser;
import javafx.stage.Modality;
import javafx.stage.Screen;
import javafx.stage.Stage;
import javafx.util.Callback;
import javafx.util.Duration;

/*
    ---------------
    GUI.java
    ---------------
    (C) Copyright 2026.

    Original Author:  Dirk Pawlaszczyk
    Contributor(s):   -;


    Project Info:  https://github.com/pawlaszczyk/fqlite

	Licensed under the Apache License, Version 2.0 (the "License");
	you may not use this file except in compliance with the License.
	You may obtain a copy of the License at

	    http://www.apache.org/licenses/LICENSE-2.0

	Unless required by applicable law or agreed to in writing, software
	distributed under the License is distributed on an "AS IS" BASIS,
	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
	See the License for the specific language governing permissions and
	limitations under the License.

*/

/**
 * This class offers a basic graphical user interface. It is based on JavaFX
 * and extends the class <code>Application</code>.
 * Most of the decoration code was generated manually.
 * If you want to start FQLite in graphic mode, you have to call this class.
 * It contains a main()-function.
 *     __________    __    _ __
 *    / ____/ __ \  / /   (_) /____
 *   / /_  / / / / / /   / / __/ _ \
 *  / __/ / /_/ / / /___/ / /_/  __/
 * /_/    \___\_\/_____/_/\__/\___/
 *
 *
 *
 * @author Dirk Pawlaszczyk
 *
 *
 */

public class GUI extends Application {


	private enum Theme {DARK, LIGHT}

	Button themeBtn;
	Button filterBtn;
	private boolean filterActive = false;

	private record ThemeColors(
			String bgRoot, String bgPane, String bgControl, String bgToolbar,
			String bgSelected, String bgHover, String divider, String border,
			String textMain, String textMuted, String textTab, String textTabSel,
			String textArea, String textDropHint,
			String toggleBg, String toggleText, String toggleLabel
	) {
	}

	private static final GUI.ThemeColors DARK = new GUI.ThemeColors(
			"#1e2330", "#181d2a", "#181d2a", "#1a1f2e",
			"#3a4a7a", "#2d3a5e", "#2d3550", "#2d3550",
			"#c8d0e8", "#7080a8", "#8898c0", "#ffffff",
			"#a8c8a0", "#3a4a7a",
			"#2d3a5e", "#c8d0e8", "☀  Light"
	);

	private static final GUI.ThemeColors LIGHT = new GUI.ThemeColors(
			"#f0f2f8", "#ffffff", "#ffffff", "#e4e8f4",
			"#c0d0f0", "#dce4f8", "#b8c4e0", "#c8d0e0",
			"#1a2040", "#6070a0", "#4050a0", "#0a1030",
			"#1a3a1a", "#a0b0d0",
			"#d0d8f0", "#1a2040", "🌙  Dark"
	);


	private static int icon_size_in_pixels = 21;

	/**
	 * Loads a toolbar/tree icon. The vector version (/name.svg) is preferred;
	 * if it is missing or cannot be rendered, the bitmap (/name.png) is used.
	 */
	public static ImageView loadIcon(String name, double size) {
		ImageView view;
		try {
			view = SVGLoader.loadSvg("/" + name + ".svg", size, size);
		} catch (Exception ex) {
			AppLog.info("Could not load " + name + ".svg, falling back to PNG: " + ex);
			view = new ImageView(Objects.requireNonNull(GUI.class.getResource("/" + name + ".png")).toExternalForm());
			view.setFitWidth(size);
			view.setFitHeight(size);
			view.setPreserveRatio(true);
		}
		view.setSmooth(true);
		view.setCache(true);
		return view;
	}

	private GUI.Theme currentTheme = GUI.Theme.DARK;
	/**
	 * Callbacks notified whenever the user switches the theme.
	 */
	private final List<Runnable> themeListeners = new ArrayList<>();
	private final ChangeListener<Boolean> sharedThemeListener =
			(observable, wasDark, isDark) -> syncThemeControls();

	public static byte[] currently_selected_hex;

	public static File baseDir;

	public static int pos = 0;

	public static GUI mainwindow;
	public ConcurrentHashMap<String, javafx.scene.Node> tables = new ConcurrentHashMap<>();
	private final ConcurrentHashMap<Object, String> rowcolors = new ConcurrentHashMap<>();

	public ConcurrentHashMap<String, ObservableList<ObservableList<String>>> datasets = new ConcurrentHashMap<>();

	protected ContextMenu cm = null;
	protected MenuBar menuBar;

	public List<String> dbnames = new ArrayList<>();

	SplitPane splitPane;
	final StackPane leftSide = new StackPane();
	final VBox rightSide = new VBox();
	public static HexViewManager HEXVIEW = HexViewManager.getInstance();

	static TreeView<NodeObject> tree;
	TreeItem<NodeObject> walNode;
	TreeItem<NodeObject> rjNode;
	TreeItem<NodeObject> root = new TreeItem<>(new NodeObject("Databases", true));

	ConcurrentHashMap<String, TreeItem<NodeObject>> treeitems = new ConcurrentHashMap<>();

	ImageIcon facewink;
	ImageIcon findIcon;
	ImageIcon errorIcon;
	ImageIcon infoIcon;
	ImageIcon questionIcon;
	ImageIcon warningIcon;

	StackPane rootPane = new StackPane();

	public Stage stage;
	Scene scene;
	public static VBox topContainer;

	/* Buttons for toolbar */
	Button btnSQL;
	Button btnNodeQl;
	Button btnLLM;
	Button btnLocation;
	Button btnExport;
	Button btnExportDB;
	Button hexViewBtn;
	Button btnHTML;
	Button btnSchema;
	Button btnFTS;
	Button btnCASE;

	MenuItem cmExport;
	MenuItem mntmExportDB;
	MenuItem mntmHex;
	MenuItem mntmSQL;
	MenuItem mntmHTML;
	MenuItem mntmSchema;
	MenuItem mntmBinViewer;

	TextFlow hexDumpArea;
	String hexDumpText;
	Label formatBadge;
	Button btnBinViewer;
	FormatDetector.Format currentFormat;

	/**
	 * Launch the graphic front-end with this method.
	 */
	public static void main(String[] args) {

		/*
		 * This is needed because only one main class can be called in an
		 * executable jar archive.
		 *
		 */
		if (args.length > 0) {
			// There is a least one parameter -> check if nogui-option is set
			// take the first argument - if there is one - put to the global variables
			Global.WORKINGDIRECTORY = args[0];

		}

		// Erzwingt besseres Font- und Linien-Rendering auf manchen Systemen
		System.setProperty("prism.lcdtext", "false");
		System.setProperty("prism.text", "t2k");

		ImageIcon img = new ImageIcon(Objects.requireNonNull(GUI.class.getResource("/logo.png")));


		if (Taskbar.isTaskbarSupported()) {
			try {
				final Taskbar taskbar = Taskbar.getTaskbar();
				taskbar.setIconImage(img.getImage());
				taskbar.setIconBadge("FQLite");
			} catch (Exception err) {
				// do nothing
			}

		} else if (SystemTray.isSupported()) {
			try {
				SystemTray st = SystemTray.getSystemTray();
				TrayIcon ti = new java.awt.TrayIcon(img.getImage());
				st.add(ti);
			} catch (AWTException e) {
				// do nothing - no logo - no problem ;-)
			}
		}


		Application.launch(args);

	}

	/**
	 * Constructor of the user interface class.
	 */
	@Override
	public void start(Stage stage) throws Exception {

		stage.setOnCloseRequest(e -> exitApp());


		HexViewManager.setParent(stage);

		baseDir = new File(System.getProperty("user.home"), ".fqlite");

		//Attach the icon to the stage/window
		stage.getIcons().add(new Image(Objects.requireNonNull(GUI.class.getResourceAsStream("/logo.png"))));


		/* create hidden directory inside the user's home */
		Path pp = Path.of(baseDir.getAbsolutePath());
		if (!Files.exists(pp)) {
			// path does not exist at the moment -> create a new hidden folder
			baseDir.mkdir();
		}

		clearCacheFromPreviousRun();

		this.stage = stage;
		mainwindow = this;

		stage.setTitle("FQLite Carving Tool");

		ImageView iv = loadIcon("icon24_root", icon_size_in_pixels - 4);
		root.setGraphic(iv);
		root.setExpanded(true);

		MenuItem mntopen = new MenuItem("Open Database...");
		mntopen.setAccelerator(KeyCombination.keyCombination("Ctrl+O"));
		mntopen.setOnAction(e -> open_db(null));

		cmExport = new MenuItem("Export Node to CSV...");
		cmExport.setAccelerator(KeyCombination.keyCombination("Ctrl+X"));
		cmExport.setDisable(true);
		cmExport.setOnAction(e -> doExport());

		mntmExportDB = new MenuItem("Export to a new SQLite database");
		mntmExportDB.setOnAction(e -> doExportDB());
		mntmExportDB.setDisable(true);

		mntmHTML = new MenuItem("HTML Export...");
		mntmHTML.setOnAction(e -> doExportHTML());
		mntmHTML.setDisable(true);

		mntmSchema = new MenuItem("Schema Analyzer...");
		mntmSchema.setOnAction(e -> doAnalyzeSchema());
		mntmSchema.setDisable(true);

		MenuItem mntLighthouse = new MenuItem("Open in Lighthouse (read-only, large databases)...");
		mntLighthouse.setOnAction(e -> openLighthouseDirect(null));

		MenuItem mntclose = new MenuItem("Close All");
		mntclose.setAccelerator(KeyCombination.keyCombination("Ctrl+D"));
		mntclose.setOnAction(e -> closeAll());

		MenuItem mntmExit = new MenuItem("Exit");
		mntmExit.setAccelerator(KeyCombination.keyCombination("Alt+F4"));
		mntmExit.setOnAction(e -> exitApp());

		MenuItem mntAbout = new MenuItem("About...");
		mntAbout.setOnAction(e -> new AboutDialog(topContainer));
		MenuItem mntmLog = new MenuItem("View Log...");
		mntmLog.setOnAction(e -> showLog());

		MenuItem mntmProp = new MenuItem("Settings...");
		mntmProp.setOnAction(e -> showPropertyWindow());

		mntmSQL = new MenuItem("SQL-Analyzer...");
		mntmSQL.setDisable(true);
		mntmSQL.setOnAction(e -> showSqlWindow(null, getDatabaseNode()));

		mntmHex = new MenuItem("Hex-Viewer...");
		mntmHex.setDisable(true);
		mntmHex.setOnAction(e -> openHexViewer());

		// Eigenständiges Analyse-Fenster für Protobuf/BPList/XML/JSON/SEGB/etc.
		// (Drag&Drop bzw. eigener "Open..."-Dialog im Fenster selbst) — benötigt
		// keine geöffnete Datenbank, daher nicht Teil der mntm*.setDisable(active)-Gruppe.
		mntmBinViewer = new MenuItem("BinViewer...");
		mntmBinViewer.setOnAction(e -> new BinViewer(new Stage()));

		MenuItem mntmHelp = new MenuItem("Help");
		mntmHelp.setOnAction(e -> showHelp()
		);

		SeparatorMenuItem sep = new SeparatorMenuItem();
		SeparatorMenuItem sep2 = new SeparatorMenuItem();

		Menu mnFiles = new Menu("File");
		Menu mnExport = new Menu("Export");
		Menu mnAnalyze = new Menu("Analyze");
		Menu mnInfo = new Menu("Info");

		Menu mnRecent = new Menu("Open Recent");
		// The submenu is rebuilt whenever the list changes - not only when the
		// File menu opens: on macOS the showing events of menu bar menus are
		// not reliable, the entries opened during a session were missing.
		fillRecentMenu(mnRecent);
		RecentFiles.addListener(() -> {
			if (Platform.isFxApplicationThread()) fillRecentMenu(mnRecent);
			else Platform.runLater(() -> fillRecentMenu(mnRecent));
		});
		mnFiles.setOnShowing(e -> fillRecentMenu(mnRecent));
		mnFiles.getItems().addAll(mntopen, mntLighthouse, mnRecent, sep, mntclose, sep2, mntmProp, mntmExit);
		mnExport.getItems().addAll(cmExport, mntmExportDB, mntmHTML);
		MenuItem mntmForensics = new MenuItem("Forensic analysis (row history, missing rows, index entries, evidence)...");
		mntmForensics.setOnAction(e -> showForensicsWindow());
		MenuItem mntmTimeline = new MenuItem("Timeline...");
		mntmTimeline.setOnAction(e -> new fqlite.ui.TimelineWindow(this).show());
		MenuItem mntmAudit = new MenuItem("Audit report (header, pages, WAL frames, time travel)...");
		mntmAudit.setOnAction(e -> showAuditWindow());
		MenuItem mntmTriggers = new MenuItem("Triggers explained...");
		mntmTriggers.setOnAction(e -> fqlite.ui.TriggerWindow.show(this));
		MenuItem mntmPalette = new MenuItem("Command palette...");
		mntmPalette.setAccelerator(KeyCombination.keyCombination("Shortcut+K"));
		mntmPalette.setOnAction(e -> fqlite.ui.CommandPalette.show(this));
		mnAnalyze.getItems().addAll(mntmSQL, mntmHex, mntmSchema, mntmTriggers, new SeparatorMenuItem(), mntmForensics, mntmAudit, mntmTimeline,
				new SeparatorMenuItem(), mntmBinViewer, new SeparatorMenuItem(), mntmPalette);

		Menu mnCase = new Menu("Case");
		MenuItem mntmCaseOpen = new MenuItem("Open folder as case...");
		mntmCaseOpen.setOnAction(e -> fqlite.ui.CaseWindow.show(this, 0));
		MenuItem mntmCaseView = new MenuItem("Case overview and search...");
		mntmCaseView.setOnAction(e -> fqlite.ui.CaseWindow.show(this, 1));
		MenuItem mntmCaseTimeline = new MenuItem("Case timeline...");
		mntmCaseTimeline.setOnAction(e -> new fqlite.ui.TimelineWindow(this).show());
		mnCase.getItems().addAll(mntmCaseOpen, mntmCaseView, mntmCaseTimeline);
		mnInfo.getItems().addAll(mntmHelp, mntmLog, mntAbout);

		/* MenuBar */
		menuBar = new MenuBar();
		menuBar.getMenus().addAll(mnFiles, mnExport, mnAnalyze, mnCase, mnInfo);

		splitPane = new SplitPane();

		Label starthere = new Label();
		starthere.setMaxSize(100, 100);
		starthere.setTooltip(new Tooltip("Drag your files here"));

		iv = loadIcon("icon24_dragdrop", 96);
		starthere.setGraphic(iv);
		//starthere.setOnAction(e->open_db(null));
		rootPane.setAlignment(Pos.CENTER);
		rootPane.getChildren().add(starthere);
		rootPane.setPrefHeight(4000);

		prepare_tree();
		leftSide.getChildren().add(tree);

		splitPane.getItems().add(leftSide);
		splitPane.getItems().add(rightSide);

		SplitPane.setResizableWithParent(leftSide, true);
		SplitPane.setResizableWithParent(rightSide, true);

		ToolBar toolBar = new ToolBar();

		//openDB_gray.png
		Button btnOeffne = new Button();
		iv = loadIcon("icon24_openn", icon_size_in_pixels);
		btnOeffne.setGraphic(iv);
		btnOeffne.setOnAction(e -> open_db(null));
		btnOeffne.setTooltip(new Tooltip("Open database file"));
		toolBar.getItems().add(btnOeffne);

		Button btnClose = new Button();
		iv = loadIcon("icon24_closee", icon_size_in_pixels);
		btnClose.setGraphic(iv);
		btnClose.setTooltip(new Tooltip("Close All"));
		toolBar.getItems().add(btnClose);
		btnClose.setOnAction(e -> closeAll());

		Button about = new Button();
		iv = loadIcon("icon24_helpp", icon_size_in_pixels);
		about.setGraphic(iv);
		about.setOnAction(e -> showHelp());


		//properties.png
		Button btnProp = new Button();
		iv = loadIcon("icon24_settingss", icon_size_in_pixels);
		btnProp.setGraphic(iv);
		btnProp.setTooltip(new Tooltip("Open setting window"));
		toolBar.getItems().add(btnProp);
		btnProp.setOnAction(e -> showPropertyWindow());


		about.setTooltip(new Tooltip("Get help"));
		toolBar.getItems().add(about);

		// exit3_gray.png
		Button btnexit = new Button();
		iv = loadIcon("icon24_exitt", icon_size_in_pixels);
		btnexit.setGraphic(iv);
		btnexit.setTooltip(new Tooltip("Exit FQLite"));
		btnexit.setOnAction(e -> exitApp());
		toolBar.getItems().add(btnexit);


		toolBar.getItems().add(new Separator());

		hexViewBtn = new Button();
		iv = loadIcon("icon24_hexx", icon_size_in_pixels);
		hexViewBtn.setGraphic(iv);
		hexViewBtn.setDisable(true);
		hexViewBtn.setTooltip(new Tooltip("Show database in HexView"));
		hexViewBtn.setOnAction(e -> openHexViewer());
		toolBar.getItems().add(hexViewBtn);

		btnSchema = new Button();
		iv = loadIcon("icon24_schema", icon_size_in_pixels);
		btnSchema.setGraphic(iv);
		btnSchema.setOnAction(e -> doAnalyzeSchema());
		btnSchema.setDisable(true);
		btnSchema.setTooltip(new Tooltip("Analyze database schema"));
		toolBar.getItems().add(btnSchema);


		btnFTS = new Button();
		iv = loadIcon("icon24_searchh", icon_size_in_pixels);
		btnFTS.setGraphic(iv);
		btnFTS.setDisable(true);
		btnFTS.setTooltip(new Tooltip("Start Free Text Search on database"));
		toolBar.getItems().add(btnFTS);
		btnFTS.setOnAction(e -> {
			showFTSDialog();
		});


		btnSQL = new Button();
		iv = loadIcon("icon24_analyzer", icon_size_in_pixels);
		btnSQL.setGraphic(iv);
		btnSQL.setDisable(true);
		btnSQL.setTooltip(new Tooltip("Open SQL-Analyzer"));
		toolBar.getItems().add(btnSQL);
		btnSQL.setOnAction(e -> showSqlWindow(null, getDatabaseNode()));

		btnNodeQl = new Button();
		btnNodeQl.setGraphic(loadIcon("icon24_nodeql", icon_size_in_pixels));
		btnNodeQl.setDisable(true);
		btnNodeQl.setTooltip(new Tooltip("Open NodeQL Builder"));
		btnNodeQl.setOnAction(e -> showNodeQlBuilder());
		toolBar.getItems().add(btnNodeQl);

		btnLLM = new Button();
		iv = loadIcon("icon24_reasoning", icon_size_in_pixels);
		btnLLM.setGraphic(iv);
		btnLLM.setDisable(true);
		btnLLM.setTooltip(new Tooltip("Open SQL-Agent"));
		toolBar.getItems().add(btnLLM);
		btnLLM.setOnAction(e -> showLLMWindow());


		btnLocation = new Button();
		iv = loadIcon("icon24_location", icon_size_in_pixels);
		btnLocation.setGraphic(iv);
		btnLocation.setDisable(true);
		btnLocation.setTooltip(new Tooltip("Call the Lighthouse Plugin for cell tower analysis"));
		toolBar.getItems().add(btnLocation);
		btnLocation.setOnAction(e -> showMap());

		toolBar.getItems().add(new Separator());

		btnExport = new Button();
		iv = loadIcon("icon24_csvv", icon_size_in_pixels);
		btnExport.setGraphic(iv);
		btnExport.setOnAction(e -> doExport());
		btnExport.setDisable(true);
		btnExport.setTooltip(new Tooltip("Export database to CSV"));
		toolBar.getItems().add(btnExport);


		btnHTML = new Button();
		iv = loadIcon("icon24_htmll", icon_size_in_pixels);
		btnHTML.setGraphic(iv);
		btnHTML.setOnAction(e -> doExportHTML());
		btnHTML.setDisable(true);
		btnHTML.setTooltip(new Tooltip("Export database to HTML"));
		toolBar.getItems().add(btnHTML);


		btnCASE = new Button();
		iv = loadIcon("icon24_case", icon_size_in_pixels);
		btnCASE.setGraphic(iv);
		btnCASE.setOnAction(e -> doExportCASE());
		btnCASE.setDisable(true);
		btnCASE.setTooltip(new Tooltip("Export database to CASE Report"));
		toolBar.getItems().add(btnCASE);

		btnExportDB = new Button();
		iv = loadIcon("icon24_export", icon_size_in_pixels);
		btnExportDB.setGraphic(iv);
		btnExportDB.setDisable(true);
		btnExportDB.setOnAction(e -> doExportDB());
		btnExportDB.setTooltip(new Tooltip("Export database to new database"));
		toolBar.getItems().add(btnExportDB);

		toolBar.getItems().add(new Separator());


		themeBtn = new Button(ThemeManager.toggleLabel());
		themeBtn.setOnAction(e -> toggleTheme());
		themeBtn.setStyle(ThemeManager.toggleBtnStyle());

		filterBtn = new Button("⊘ Show populated tables only");
		filterBtn.setTooltip(new Tooltip("Nur Tabellen mit Datensätzen anzeigen / Alle Tabellen anzeigen"));
		filterBtn.setStyle(
				"-fx-background-color: #2d3a5e;"
				+ "-fx-text-fill: #c8d0e8;"
				+ "-fx-background-radius: 4;"
				+ "-fx-font-size: 12px;"
				+ "-fx-padding: 4 10 4 10;");
		filterBtn.setOnAction(e -> {
			filterActive = !filterActive;
			if (filterActive) {
				filterBtn.setText("✔  Show populated tables only");
				filterBtn.setStyle(
						"-fx-background-color: #1a6b2a;"
						+ "-fx-text-fill: #ffffff;"
						+ "-fx-background-radius: 4;"
						+ "-fx-font-size: 12px;"
						+ "-fx-font-weight: bold;"
						+ "-fx-padding: 4 10 4 10;");
			} else {
				filterBtn.setText("⊘  Show populated tables only");
				filterBtn.setStyle(
						"-fx-background-color: #2d3a5e;"
						+ "-fx-text-fill: #c8d0e8;"
						+ "-fx-background-radius: 4;"
						+ "-fx-font-size: 12px;"
						+ "-fx-padding: 4 10 4 10;");
			}
			applyTableFilter();
		});

		Region spacer = new Region();
		HBox.setHgrow(spacer, Priority.ALWAYS); // let the Spacer fill the remaing place

		toolBar.getItems().add(spacer);
		toolBar.getItems().add(filterBtn);
		toolBar.getItems().add(new Separator());
		toolBar.getItems().add(themeBtn);

		URL url = GUI.class.getResource("/facewink.png");
		assert url != null;
		facewink = new ImageIcon(url);

		url = GUI.class.getResource("/error-48.png");
		assert url != null;
		errorIcon = new ImageIcon(url);

		url = GUI.class.getResource("/information-48.png");
		assert url != null;
		infoIcon = new ImageIcon(url);

		url = GUI.class.getResource("/question-48.png");
		assert url != null;
		questionIcon = new ImageIcon(url);

		url = GUI.class.getResource("/warning-48.png");
		assert url != null;
		warningIcon = new ImageIcon(url);


		/*
		    Bring together all components:
		 */
		topContainer = new VBox();
		topContainer.getChildren().add(menuBar);
		topContainer.getChildren().addAll(toolBar);
		topContainer.getChildren().add(splitPane);
		scene = new Scene(topContainer, Screen.getPrimary().getVisualBounds().getWidth() * 0.9, Screen.getPrimary().getVisualBounds().getHeight() * 0.9);
		ThemeManager.register(scene);   // ← register main window
		scene.getAccelerators().put(new KeyCodeCombination(KeyCode.K, KeyCombination.CONTROL_DOWN),
				() -> fqlite.ui.CommandPalette.show(this));
		ThemeManager.darkProperty().addListener(sharedThemeListener);
		stage.addEventHandler(javafx.stage.WindowEvent.WINDOW_HIDDEN, event -> {
			ThemeManager.darkProperty().removeListener(sharedThemeListener);
			ThemeManager.unregister(scene);
		});
		VBox.setVgrow(splitPane, Priority.ALWAYS);

		stage.showingProperty().addListener(new ChangeListener<>() {

			@Override
			public void changed(ObservableValue<? extends Boolean> observable, Boolean oldValue, Boolean newValue) {
				if (newValue) {
					splitPane.setDividerPositions(0.25f);
					observable.removeListener(this);
				}
			}
		});


		tree.setOnContextMenuRequested(event -> {
			hideContextMenu();

			TreeItem<NodeObject> node = tree.getSelectionModel().getSelectedItem();
			if (node == null || node == root) {
				cm = createContextMenu(CtxTypes.ROOT);
			} else if (null != node.getValue()) {

				NodeObject no = node.getValue();

				if (node.getValue().isTable)
					cm = createContextMenu(CtxTypes.TABLE);
				else
					cm = createContextMenu(CtxTypes.DATABASE);


			}

			tree.setContextMenu(cm);
			cm.show(tree, event.getScreenX(), event.getScreenY());
			cm.show(tree.getScene().getWindow(), event.getScreenX(), event.getScreenY());

		});

		// OnDrag a file Over
		scene.setOnDragOver(event -> {
			Dragboard db = event.getDragboard();
			if (db.hasFiles()) {
				event.acceptTransferModes(TransferMode.COPY);
			} else {
				event.consume();
			}
		});

		// Dropping over surface
		scene.setOnDragDropped(event -> {
			Dragboard db = event.getDragboard();
			boolean success = false;
			if (db.hasFiles()) {
				success = true;
				/*
				 * Several files can be dropped at once. All .xml files among
				 * them are imported together into one shared SQLite database
				 * (see importXmlFilesCombined); everything else continues to
				 * be opened individually, same as before.
				 */
				List<File> xmlDropped = new ArrayList<>();
				List<File> otherDropped = new ArrayList<>();
				for (File file : db.getFiles()) {
					if (file.getName().toLowerCase(Locale.ROOT).endsWith(".xml")) {
						xmlDropped.add(file);
					} else {
						otherDropped.add(file);
					}
				}
				if (!xmlDropped.isEmpty()) {
					importXmlFilesCombined(xmlDropped);
				}
				for (File file : otherDropped) {
					open_db(file);
				}
			}
			event.setDropCompleted(success);
			event.consume();
		});


		tree.autosize();
		stage.setScene(scene);
		loadConfiguration();
		stage.centerOnScreen();
		stage.sizeToScene();
		toggleTheme();
		stage.show();
		stage.toFront();
		stage.requestFocus();

	}

	private String themeBtnStyle(GUI.ThemeColors c) {
		return "-fx-background-color: " + c.toggleBg() + ";"
			   + "-fx-text-fill: " + c.toggleText() + ";"
			   + "-fx-background-radius: 4;"
			   + "-fx-font-size: 12px;"
			   + "-fx-padding: 4 10 4 10;";
	}

	// ══════════════════════════════════════════════════════════════════════
	// Theme
	// ══════════════════════════════════════════════════════════════════════

	private void toggleTheme() {
		ThemeManager.setDark(!ThemeManager.isDark());
	}

	private void syncThemeControls() {
		currentTheme = ThemeManager.isDark() ? GUI.Theme.DARK : GUI.Theme.LIGHT;

		if (tree != null) tree.refresh();
		// Update the toggle button label/style
		if (themeBtn != null) {
			themeBtn.setText(ThemeManager.toggleLabel());
			themeBtn.setStyle(ThemeManager.toggleBtnStyle());
		}
		// Re-color any existing text in the hex dump area
		if (hexDumpArea != null) {
			javafx.scene.paint.Color hexTextColor = javafx.scene.paint.Color.web(
					(currentTheme == GUI.Theme.DARK) ? DARK.textArea() : LIGHT.textArea());
			hexDumpArea.getChildren().forEach(node -> {
				if (node instanceof Text t) t.setFill(hexTextColor);
			});
		}
		// Notify all registered theme-change listeners (e.g. open SQLWindow instances)
		themeListeners.forEach(Runnable::run);
	}

	private void applyTheme() {
		// Delegate entirely to ThemeManager – it handles the main scene and all dialogs
		ThemeManager.setDark(currentTheme == GUI.Theme.DARK);
		if (themeBtn != null) {
			themeBtn.setText(ThemeManager.toggleLabel());
			themeBtn.setStyle(ThemeManager.toggleBtnStyle());
		}
	}

	/**
	 * Returns {@code true} when the dark theme is currently active.
	 */
	public boolean isDarkTheme() {
		return ThemeManager.isDark();
	}

	/**
	 * Registers a callback invoked whenever the user switches the theme.
	 * Child windows (e.g. SQLWindow) use this to re-style controls that cannot
	 * pick up theme changes via CSS alone.
	 */
	public void addThemeListener(Runnable listener) {
		themeListeners.add(listener);
	}

	/**
	 * Removes a previously registered theme-change callback.
	 */
	public void removeThemeListener(Runnable listener) {
		themeListeners.remove(listener);
	}


	private void showMap(){

		TreeItem<NodeObject> node = tree.getSelectionModel().getSelectedItem();

		int level = tree.getTreeItemLevel(node);

		// case: Do we have the top level?
		if (level == 1) {
			return;
		}

		if(node == null){
			return;
		}

		NodeObject nd = node.getValue();
		String tblname = nd.name;

		nd.job.loadDeferredIndex(tblname);
		ObservableList<ObservableList<String>> result = nd.job.resultlist.get(tblname);

		for (TableDescriptor td : nd.job.headers) {
			if (td.getName().equals(tblname)) {

				LocationWindow mapview = new LocationWindow(td.getName(), result, td.columnnames);
				Stage configstage = new Stage();
				configstage.setAlwaysOnTop(true);

				// LLM im Hintergrund initialisieren, falls eine Modell-Konfiguration
				// vorhanden ist — unabhängig davon ob LLMWindow je geöffnet wurde.
				initLlmForMapView(mapview);

				mapview.start(configstage);
			}
		}
	}

	/**
	 * Initialisiert das LLM für das MapView-Fenster im Hintergrund.
	 * Verwendet getDatabaseNode() — exakt wie showLLMWindow() und prepareLLM().
	 */
	private void initLlmForMapView(LocationWindow mapview) {
		initLlmForMapView(mapview, null);
	}

	/**
	 * Wie {@link #initLlmForMapView(LocationWindow)}, aber mit einer bereits
	 * geöffneten Datenbank: Ist {@code directDb} gesetzt (Lighthouse-Datei
	 * direkt und schreibgeschützt geöffnet), arbeitet das LLM auf dieser Datei,
	 * und es wird keine In-Memory-Kopie aus dem Baum angelegt.
	 */
	private void initLlmForMapView(LocationWindow mapview, QueryableDatabase directDb) {

		// Konfigurationsdatei prüfen — exakt wie in showLLMWindow()
		if (!Files.exists(Global.llmconfig)) return;

		// Datenbank-Node ermitteln — exakt wie in showLLMWindow()
		TreeItem<NodeObject> selected = directDb == null ? getDatabaseNode() : null;
		if (directDb == null && selected == null) return;

		Properties props = new Properties();
		try (InputStream input = new FileInputStream(Global.llmconfig.toFile())) {
			props.load(input);
			String model_path = props.getProperty("model_path", Global.llmconfig.toString());

			if (!model_path.isEmpty()) {
				Path p = Paths.get(model_path);

				if (Files.exists(p)) {
					final String finalModelPath = model_path;
					final TreeItem<NodeObject> finalSelected = selected;

					// Hintergrund-Thread: RAGPipeline aufbauen (kann mehrere Sekunden dauern)
					Thread llmInitThread = new Thread(() -> {
						try {
							System.out.println("[MapView] Lade LLM für MapView im Hintergrund…");

							// RAGPipeline mit Modellpfad initialisieren — wie in prepareRAG()
							RAGPipeline pipeline = new RAGPipeline(finalModelPath);

							// Direkt geöffnete Datei verwenden, sonst InMemoryDatabase
							// ermitteln oder neu anlegen — wie in prepareRAG()
							QueryableDatabase mdb;
							if (directDb != null) {
								mdb = directDb;
							} else {
								String dbname = finalSelected.getValue().name;
								if (DBManager.exists(dbname)) {
									mdb = DBManager.get(dbname);
								} else {
									mdb = createInMemoryDB(finalSelected.getValue());
								}
							}

							if (mdb == null) {
								System.err.println("[MapView] InMemoryDatabase konnte nicht erstellt werden.");
								return;
							}

							// Schema in die Pipeline laden — wie in prepareRAG()
							pipeline.initializeRetriever(mdb.getConnectionObject());

							// Ins MapView-Fenster einhängen (thread-safe via setRagPipeline)
							mapview.setRagPipeline(pipeline, mdb);

							System.out.println("[MapView] LLM erfolgreich geladen und mit MapView verbunden.");

						} catch (Exception e) {
							System.err.println("[MapView] LLM-Initialisierung fehlgeschlagen: " + e.getMessage());
						}
					}, "mapview-llm-init");
					// Niedrige Priorität: lässt dem FX Application Thread während des
					// (CPU-intensiven) Modell-Ladens genug Zeitscheiben, damit die
					// Event-Loop weiterläuft und das BS das Fenster nicht als
					// "Keine Rückmeldung" markiert.
					llmInitThread.setPriority(Thread.MIN_PRIORITY);
					llmInitThread.setDaemon(true);
					llmInitThread.start();
				}
			}
		} catch (IOException | NumberFormatException e) {
			System.err.println("[MapView] LLM-Konfiguration konnte nicht gelesen werden: " + e.getMessage());
		}
	}


	/**
	 * Opens a Lighthouse database (written by the ETSI importer) directly and
	 * read-only in the Lighthouse plugin, without fqlite's recovery.
	 *
	 * <p>In contrast to opening it via "Open Database..." and the Lighthouse
	 * button, no records are recovered into memory and no in-memory SQLite
	 * copy is created: the map is streamed from the file, and presets and
	 * query assistant run their SQL against the file itself (see
	 * {@link ReadOnlySqliteDatabase}). This makes databases of several
	 * gigabytes usable. Deleted records are not shown in this mode; for those,
	 * open the file via "Open Database..." as before.</p>
	 *
	 * @param f the database file, or {@code null} to ask the user
	 */
	/**
	 * Fills "File > Open Recent" with the recently opened databases: a
	 * database opens again the way it was opened (FQLite analysis or
	 * Lighthouse); files that no longer exist are shown disabled.
	 */
	private void fillRecentMenu(Menu menu) {
		menu.getItems().clear();
		List<RecentFiles.Entry> entries = RecentFiles.list();
		for (RecentFiles.Entry e : entries) {
			File f = e.file();
			String text = f.getName() + (e.mode() == RecentFiles.Mode.LIGHTHOUSE ? "  (Lighthouse)" : "")
					+ "   \u2014   " + (f.getParent() != null ? f.getParent() : "");
			MenuItem item = new MenuItem(text);
			item.setMnemonicParsing(false);
			item.setDisable(!f.isFile());
			item.setOnAction(ev -> {
				if (!f.isFile()) return;
				if (e.mode() == RecentFiles.Mode.LIGHTHOUSE) openLighthouseDirect(f);
				else open_db(f);
			});
			menu.getItems().add(item);
		}
		if (entries.isEmpty()) {
			MenuItem none = new MenuItem("(no recent files)");
			none.setDisable(true);
			menu.getItems().add(none);
		} else {
			MenuItem clear = new MenuItem("Clear list");
			clear.setOnAction(ev -> RecentFiles.clear());
			menu.getItems().addAll(new SeparatorMenuItem(), clear);
		}
	}

	public void openLighthouseDirect(File f) {
		File file = f;
		if (file == null) {
			FileChooser fileChooser = new FileChooser();
			fileChooser.setTitle("Open Lighthouse database (read-only)");
			fileChooser.getExtensionFilters().addAll(
					new FileChooser.ExtensionFilter("SQLite database", "*.sqlite", "*.db", "*.sqlite3")
					, new FileChooser.ExtensionFilter("<all>", "*.*"));
			file = fileChooser.showOpenDialog(this.stage);
			if (file == null) {
				return;
			}
		}

		ReadOnlySqliteDatabase db;
		try {
			db = ReadOnlySqliteDatabase.open(file);
		} catch (SQLException e) {
			AppLog.error("Lighthouse: cannot open " + file + ": " + e.getMessage());
			Alert alert = new Alert(AlertType.ERROR);
			alert.setTitle("Lighthouse");
			alert.setHeaderText("The database could not be opened read-only.");
			alert.setContentText(file.getName() + ": " + e.getMessage()
					+ "\n\nIf the file is damaged, open it via \"Open Database...\" instead.");
			alert.showAndWait();
			return;
		}
		if (!db.isLighthouseDatabase()) {
			db.close();
			Alert alert = new Alert(AlertType.INFORMATION);
			alert.setTitle("Lighthouse");
			alert.setHeaderText("Not a Lighthouse database.");
			alert.setContentText(file.getName() + " does not contain the tables response_records "
					+ "and request_metadata of the ETSI importer.");
			alert.showAndWait();
			return;
		}
		AppLog.info("Lighthouse: opened " + file + " read-only"
				+ (db.isImmutable() ? " (immutable)" : " (with -wal file)"));
		RecentFiles.add(RecentFiles.Mode.LIGHTHOUSE, file);

		LocationWindow mapview = new LocationWindow(db);
		Stage mapStage = new Stage();
		initLlmForMapView(mapview, db);
		mapview.start(mapStage);
	}

	/** Above this size, the user is offered to open an imported database directly in Lighthouse. */
	private static final long LIGHTHOUSE_DIRECT_THRESHOLD = 512L * 1024 * 1024;

	/**
	 * For large Lighthouse databases (after an ETSI import, or when such a file
	 * is opened), asks whether to open it directly in Lighthouse (read-only,
	 * streamed) instead of running fqlite's full recovery on it, which keeps
	 * every record in memory.
	 *
	 * @return {@code true} if the database was opened in Lighthouse
	 */
	private boolean offerLighthouseDirect(File db) {
		if (db.length() < LIGHTHOUSE_DIRECT_THRESHOLD) {
			return false;
		}
		try (ReadOnlySqliteDatabase probe = ReadOnlySqliteDatabase.open(db)) {
			if (!probe.isLighthouseDatabase()) {
				return false;
			}
		} catch (SQLException e) {
			return false;   // damaged, encrypted or no SQLite file: normal recovery
		}
		ButtonType direct = new ButtonType("Open in Lighthouse", ButtonBar.ButtonData.YES);
		ButtonType full = new ButtonType("Full FQLite analysis", ButtonBar.ButtonData.NO);
		Alert alert = new Alert(AlertType.CONFIRMATION, "", direct, full);
		alert.setTitle("Lighthouse");
		alert.setHeaderText(String.format("%s is a large Lighthouse database (%,d MB).", db.getName(), db.length() / (1024 * 1024)));
		alert.setContentText("Open it directly and read-only in Lighthouse? Records are read from the file "
				+ "instead of being loaded into memory.\n\n"
				+ "A full FQLite analysis (recovery of deleted records, table view) keeps all records "
				+ "in memory and may need a multiple of the file size in RAM.");
		alert.initOwner(this.stage);
		Optional<ButtonType> answer = alert.showAndWait();
		if (answer.isPresent() && answer.get() == direct) {
			openLighthouseDirect(db);
			return true;
		}
		return false;
	}

	private void showPropertyWindow() {

		SettingsDialog pd = new SettingsDialog();
		pd.start(new Stage());
	}

	private void showLLMWindow() {

		removeLLMDB();

		TreeItem<NodeObject> selected = getDatabaseNode();

		if (selected == null) {
			return;
		}

		String dbname = selected.getValue().name;


		// the configuration file for the LLM is stored in $user.home$/.fqlite/fqlitellm-config.properties
		if (Files.exists(Global.llmconfig)) {
			// file exists
			Properties props = new Properties();
			try (InputStream input = new FileInputStream(Global.llmconfig.toFile())) {
				props.load(input);
				String model_path = props.getProperty("model_path", Global.llmconfig.toString());
				//There is a config file with a path to the model inside
				if (!model_path.isEmpty()) {

					Path p = Paths.get(model_path);

					// model path is valid since the file exists
					if (Files.exists(p)) {

						// prepare autocompletion
						LLMWindow llmw = new LLMWindow(this, selected);
						prepareLLM(llmw, model_path);
						Platform.runLater(llmw::show);
						return;


					}
				}
			} catch (IOException | NumberFormatException e) {
				System.err.println("Error loading configuration: " + e.getMessage());
			}
		}


		Alert alert = new Alert(AlertType.INFORMATION);
		alert.setTitle("Warning Dialog");
		alert.setHeaderText("Couldn't find LLM");
		alert.setContentText("To use this feature, you must first download or select an LLM model.\nThe LLM settings are also available under File › Settings… › LLM.");
		alert.showAndWait();
		showConfigDialog();

	}

	/**
	 * Before each run of the LLM-Agent we first delete the selection from the last run.
	 */
	private void removeLLMDB() {
		File file = new File("testtest.json");
		if (file.exists()) {
			Path path = Paths.get("testtest.json");
			try {
				Files.delete(path);
				System.out.println("File deleted successfully");
				Path newFilePath = Paths.get("testtest.json");
				Files.createFile(newFilePath);
			} catch (IOException e) {
				System.out.println("Failed to delete the file: " + e.getMessage());
			}
		}
	}

	public void prepareLLM(LLMWindow llmw, String model_path) {


		// Popup anzeigen
		LoadingPopup popup = new LoadingPopup();
		popup.show(llmw.getPrimaryStage(), "Starting Agent...");

		// Zeitintensive Aufgabe in separatem Thread
		Thread llmPrepareThread = new Thread(() -> {
			try {
				llmw.prepareRAG(model_path);
				// Deine zeitintensive Aufgabe hier
				Platform.runLater(() -> {
					try {
						Stage configstage = new Stage();
						llmw.start(configstage);
					} catch (Exception e) {
						e.printStackTrace();
					}
				});

			} catch (Exception e) {
				e.printStackTrace();
			} finally {
				// Popup schließen
				popup.close();
			}
		});
		// Niedrige Priorität: lässt dem FX Application Thread während des
		// (CPU-intensiven) Modell-Ladens genug Zeitscheiben, damit die
		// Event-Loop weiterläuft und das BS das Fenster nicht als
		// "Keine Rückmeldung" markiert.
		llmPrepareThread.setPriority(Thread.MIN_PRIORITY);
		llmPrepareThread.setDaemon(true);
		llmPrepareThread.start();
	}

	private void showConfigDialog() {
		LLMConfigDialog dl = new LLMConfigDialog();
		Stage configstage = new Stage();
		configstage.initModality(Modality.APPLICATION_MODAL);
		dl.start(configstage);
	}

	public InMemoryDatabase createInMemoryDB(NodeObject no) {

		ExportType etype = switch (no.tabletype) {
			case 99 -> ExportType.SQLITEDB;
			case 100 -> ExportType.ROLLBACKJOURNAL;
			case 101 -> ExportType.WALARCHIVE;
			default -> null;
		};

		return no.job.createInMemoryDB(no.job.filename, no.name, etype);

	}

	public void showFTSDialog() {

		if (dbnames.isEmpty()) {

			Alert alert = new Alert(AlertType.INFORMATION);
			alert.setTitle("Information");
			alert.setContentText("You must open at least one database before you can use the analyzer.");
			alert.showAndWait();
			return;
		}

		TreeItem<NodeObject> no = getDatabaseNode();

		FileType ft = no.getValue().type;

		ConcurrentHashMap<String, ObservableList<ObservableList<String>>> data = null;

		if (ft == FileType.SQLiteDB) {
			no.getValue().job.loadAllDeferredIndexes();
			data = no.getValue().job.resultlist;
		}
		else if (ft == FileType.WriteAheadLog) {
			data = no.getValue().job.wal.resultlist;
		}
		else if (ft == FileType.RollbackJournalLog) {
			data = no.getValue().job.rol.resultlist;
		}

		if (data == null) {
			return;
		}

		var dialog = new SearchDialog(this, no.getValue().name, data, result -> {
			selectTableCell(no.getValue().name, result.tableName(), result.rowIndex(), result.colIndex());
		});
		dialog.showAndWait();

	}


	public void showSqlWindow(String statement, TreeItem<NodeObject> node) {

		if (dbnames.isEmpty()) {

			Alert alert = new Alert(AlertType.INFORMATION);
			alert.setTitle("Information");
			alert.setContentText("You must open at least one database before you can use the analyzer.");
			alert.showAndWait();
			return;
		}

		String dbname = node.getValue().name;
		InMemoryDatabase mdb;
		if (DBManager.exists(dbname)) {
			mdb = DBManager.get(dbname);
		} else {
			// 1. load recovered data to Memory (SQLite in Memory DB)
			mdb = createInMemoryDB(node.getValue());
		}


		Platform.runLater(() -> {
			// 2. now open SQL Analyzer
			SQLWindow sql = new SQLWindow(this, node, dbname, mdb, statement);
			Stage sqlstage = new Stage();
			sql.start(sqlstage);
			Platform.runLater(() -> {
				sql.show();
			});
		});

	}

	private void showNodeQlBuilder() {
		TreeItem<NodeObject> databaseNode = getDatabaseNode();
		if (databaseNode == null) {
			return;
		}

		String dbname = databaseNode.getValue().name;
		InMemoryDatabase database = DBManager.exists(dbname)
				? DBManager.get(dbname)
				: createInMemoryDB(databaseNode.getValue());
		if (database == null) {
			return;
		}

		new NodeQlBuilderWindow(this, databaseNode, database, stage).show();
	}

	private static void showWarning(Stage stage, String details) {
		Alert alert = new Alert(AlertType.INFORMATION);
		alert.setTitle("user infomation");
		alert.setContentText(details);
		alert.initOwner(stage);
		alert.showAndWait();
	}

	public void openHexViewer() {
		TreeItem<NodeObject> node = getDatabaseNode();
		if (node == null || node == root) {

		} else if (null != node.getValue()) {
			NodeObject no = node.getValue();

			// prepare Hex-View of DB-File
			if (no.type == FileType.SQLiteDB) {
				if (null != no.job) {

					HEXVIEW.load(no.job.path);
				}
			}
			// prepare Hex-View of WAL-File
			else if (no.type == FileType.WriteAheadLog) {

				if (null != no.job.wal) {

					HEXVIEW.load(no.job.wal.path);

				}
			}
			// prepare Hex-View of Rollback-Journal
			else if (no.type == FileType.RollbackJournalLog) {

				if (null != no.job.rol) {

					HEXVIEW.load(no.job.rol.path);
				}


			}
		}


		Platform.runLater(() -> {
			try {
				HEXVIEW.show();
			} catch (Exception e) {
				e.printStackTrace();
			}
		});


	}


	private void showHelp() {
		Platform.runLater(() -> new UserGuideWindow().start(new Stage()));

	}

	final GUI gui = this;

	private void showLocation(double latitude, double longitude) {
		Platform.runLater(new Runnable() {

			public void run() {
				gui.getHostServices().showDocument("https://www.openstreetmap.org/?mlat=" + latitude + "&mlon=" + longitude);
			}
		});
	}

	private void hideContextMenu() {
		if (null != cm)
			cm.hide();
	}

	private void showLog() {
		fqlite.log.AppLogWindow logwindow = new fqlite.log.AppLogWindow();

		Stage stage = new Stage();
		try {
			logwindow.start(stage);
		} catch (Exception e) {
			e.printStackTrace();
		}

	}

	@SuppressWarnings("unlikely-arg-type")
	/**
	 * @param the type of node
	 * @return the new ContextMenu
	 */
	private ContextMenu createContextMenu(CtxTypes type) {

		final ContextMenu contextMenu = new ContextMenu();

		MenuItem cmCloseSingle = new MenuItem("Close database file");
		cmCloseSingle.setOnAction(e -> {
			TreeItem<NodeObject> node = tree.getSelectionModel().getSelectedItem();
			if (node == null || node.getValue().isRoot) {
				//root node -> do nothing
			} else if (null != node.getValue()) {
				NodeObject no = node.getValue();
				if (no.job != null && no.tabletype == 99)
					verifyEvidenceAsync(List.of(no.job.path));
				boolean remove = node.getParent().getChildren().remove(node);
				if (remove) {
					AppLog.info(" Database " + no.name + " closed.");
					this.tables.remove(no);
					this.treeitems.remove(no);
				}
				if (null == no.job) {
				}
			}
		});


		MenuItem mntopen = new MenuItem("Open Database...");
		mntopen.setOnAction(e -> open_db(null));

		MenuItem cmExport;
		if (type == CtxTypes.TABLE)
			cmExport = new MenuItem("Export Table...");
		else
			cmExport = new MenuItem("Export Database to CSV...");

		cmExport.setAccelerator(KeyCombination.keyCombination("Ctrl+X"));
		cmExport.setOnAction(e -> doExport());

		MenuItem cmExport2DB;
		cmExport2DB = new MenuItem("Export to new Database...");
		cmExport2DB.setOnAction(e -> doExportDB());
		MenuItem cmSQLAnalyser;
		cmSQLAnalyser = new MenuItem("Inspect with SQL-Analyzer...");
		cmSQLAnalyser.setOnAction(e -> showSqlWindow(null, getDatabaseNode()));

		MenuItem cmHex = new MenuItem("Open HexViewer");
		cmHex.setAccelerator(KeyCombination.keyCombination("Ctrl+H"));
		cmHex.setOnAction(e -> openHexViewer());

		SeparatorMenuItem sepA = new SeparatorMenuItem();
		SeparatorMenuItem sepB = new SeparatorMenuItem();
		SeparatorMenuItem sepC = new SeparatorMenuItem();


		contextMenu.getItems().addAll(sepA, mntopen, cmCloseSingle, sepB, cmExport, cmExport2DB, sepC, cmSQLAnalyser, cmHex);

		if (type == CtxTypes.ROOT) {
			cmExport.setDisable(true);
			cmExport2DB.setDisable(true);
			cmCloseSingle.setDisable(true);
			cmHex.setDisable(true);
			cmSQLAnalyser.setDisable(true);
		}

		if (type == CtxTypes.DATABASE) {
			cmExport.setDisable(false);
			cmExport2DB.setDisable(false);
			cmCloseSingle.setDisable(false);
			cmHex.setDisable(false);
			cmSQLAnalyser.setDisable(false);
		}

		if (type == CtxTypes.TABLE) {
			cmExport.setDisable(false);
			cmExport2DB.setDisable(true);
			cmHex.setDisable(false);
			cmCloseSingle.setDisable(true);
			cmSQLAnalyser.setDisable(false);
		}

		return contextMenu;
	}


	/**
	 * Delete all Files from a previous run of the program.
	 */
	private void clearCacheFromPreviousRun() {

		if (baseDir != null) {

			try {
				File[] cache = baseDir.listFiles();

				if (null == cache)
					return;

				for (File file : Objects.requireNonNull(baseDir.listFiles()))
					if (!file.isDirectory() && !file.getName().endsWith(".conf") && !file.getName().endsWith(".properties")) {
						file.delete();
					}
			} catch (Exception err) {
				// do nothing - no cache directory
			}
		}


	}

	/**
	 * This method loads the file fqlite.conf from .fqlite directory.
	 * The directory is hidden and normally resides in the user's home directory.
	 */
	private void loadConfiguration() {

		//check if settings.conf file exists
		String path = baseDir.getAbsolutePath() + File.separator + "fqlite.conf";
		Properties appProps = new Properties();

		/*
		 * Example: configuration file
		 *
		 * #Mon Aug 12 19:01:12 CEST 2024
		 * CSV_SEPARATOR=;
		 * EXPORTMODE=DONTEXPORT
		 * EXPORT_THEADER=true
		 * LOG-LEVEL=INFO
		 * font_name=Tamil Sangam MN
		 * font_size=14.0
		 * font_style=Bold
		 */
		try {
			appProps.load(new FileInputStream(path));
			Limits.load(appProps);
			ThemeManager.applyToAll();

			Object value = appProps.get("EXPORTMODE");
			if (null != value)
				Global.EXPORT_MODE = Global.EXPORT_MODES.valueOf((String) value);

			Object svalue = appProps.get("SEPARATOR");
			if (null != svalue)
				Global.CSV_SEPARATOR = (String) svalue;

			Object tvalue = appProps.get("EXPORT_THEADER");
			if (null != tvalue) {
				Global.EXPORTTABLEHEADER = tvalue.equals("true");
			}

			Object cvalue = appProps.get("CSV_SEPARATOR");
			if (null != cvalue) {
				Global.CSV_SEPARATOR = (String) cvalue;
			}

			Object lvalue = appProps.get("LOG-LEVEL");
			if (null != lvalue) {
				Global.LOGLEVEL = Level.parse((String) lvalue);
			}

			if (appProps.containsKey("TIMESTAMP_FORMAT"))
				Global.TIMESTAMP_FORMAT = appProps.getProperty("TIMESTAMP_FORMAT");

			if (appProps.containsKey("TIMESTAMP_USE_UTC"))
				Global.TIMESTAMP_USE_UTC = "true".equals(appProps.getProperty("TIMESTAMP_USE_UTC"));

			// OpenCelliD CSV
			if (appProps.containsKey("OPENCELLID_CSV")) {
				String csv = appProps.getProperty("OPENCELLID_CSV");
				if (csv != null && !csv.isBlank()) {
					java.nio.file.Path csvPath = Paths.get(csv.trim());
					if (Files.exists(csvPath)) {
						fqlite.timemap.CellTowerResolver.getInstance().setCsvPath(csvPath);
						fqlite.timemap.CellTowerResolver.getInstance().loadAsync();
						System.out.println("[Config] OpenCelliD CSV geladen: " + csvPath);
					} else {
						System.out.println("[Config] OpenCelliD CSV nicht gefunden: " + csvPath);
					}
				}
			}

			// Online-Kartenkacheln (OpenStreetMap), Standard: erlaubt
			if ("false".equals(appProps.getProperty("ONLINE_TILES_ENABLED"))) {
				fqlite.timemap.TileCache.getInstance().setOnlineEnabled(false);
				System.out.println("[Config] Online-Kartenkacheln deaktiviert (nur offline).");
			}

			// beaconDB Online-Fallback
			if ("true".equals(appProps.getProperty("BEACONDB_ENABLED"))) {
				fqlite.timemap.BeaconDbClient.getInstance().setEnabled(true);
				System.out.println("[Config] beaconDB Online-Fallback aktiviert.");
			}

			// Lokale TAC-Datenbank
			if (appProps.containsKey("TACDB_PATH")) {
				String tacDb = appProps.getProperty("TACDB_PATH");
				if (tacDb != null && !tacDb.isBlank()) {
					java.nio.file.Path tacDbPath = Paths.get(tacDb.trim());
					if (Files.exists(tacDbPath)) {
						fqlite.timemap.TacLocalDatabase.getInstance().setFilePath(tacDbPath);
						fqlite.timemap.TacLocalDatabase.getInstance().loadAsync();
						System.out.println("[Config] Lokale TAC-Datenbank geladen: " + tacDbPath);
					} else {
						System.out.println("[Config] Lokale TAC-Datenbank nicht gefunden: " + tacDbPath);
					}
				}
			}

			// IMEI/TAC-Gerätelookup (HiCellTek)
			if (appProps.containsKey("TACLOOKUP_APIKEY")) {
				fqlite.timemap.TacLookupService.setApiKey(appProps.getProperty("TACLOOKUP_APIKEY"));
			}
			if ("true".equals(appProps.getProperty("TACLOOKUP_ENABLED"))) {
				fqlite.timemap.TacLookupService.setEnabled(true);
				System.out.println("[Config] IMEI/TAC-Gerätelookup (HiCellTek) aktiviert.");
			}

			// MBTiles Offline-Karte
			if (appProps.containsKey("MBTILES_PATH")) {
				String mbt = appProps.getProperty("MBTILES_PATH");
				if (mbt != null && !mbt.isBlank()) {
					java.nio.file.Path mbtPath = Paths.get(mbt.trim());
					if (Files.exists(mbtPath)) {
						fqlite.timemap.TileCache.getInstance().setMbTilesPath(mbtPath);
						System.out.println("[Config] MBTiles Offline-Karte gesetzt: " + mbtPath);
					} else {
						System.out.println("[Config] MBTiles-Datei nicht gefunden: " + mbtPath);
					}
				}
			}

		} catch (Exception e) {
			System.out.println(" Couldn't find settings.conf file. Create a new one.");
			FileOutputStream firsttime;
			try {
				firsttime = new FileOutputStream(path);
				firsttime.close();
			} catch (IOException e1) {
				e1.printStackTrace();
			}
		}

	}


	/**
	 * Close all database nodes that are currently open.
	 */
	/**
	 * Verifies size, modification time and SHA-256 of the evidence files of the given
	 * databases against the values at open time (background thread). A change is reported in
	 * a dialog, every result is written to the log.
	 */
	public void verifyEvidenceAsync(List<String> dbPaths) {
		List<String> paths = new ArrayList<>(dbPaths);
		if (paths.isEmpty())
			return;
		Thread t = new Thread(() -> {
			List<fqlite.forensics.Evidence.Check> changed = new ArrayList<>();
			int n = 0;
			for (String p : paths)
				for (fqlite.forensics.Evidence.Check c : fqlite.forensics.Evidence.close(p)) {
					n++;
					if (!c.unchanged())
						changed.add(c);
				}
			final int total = n;
			if (!changed.isEmpty())
				Platform.runLater(() -> {
					Alert alert = new Alert(AlertType.WARNING);
					alert.setTitle("Evidence changed");
					alert.setHeaderText(changed.size() + " of " + total + " evidence file(s) changed while open");
					StringBuilder sb = new StringBuilder();
					for (fqlite.forensics.Evidence.Check c : changed)
						sb.append(c.describe()).append("\n");
					alert.setContentText(sb.toString());
					alert.show();
				});
		}, "evidence-verify");
		t.setDaemon(false);       // finish the verification even if the window closes
		t.start();
	}

	/** verifies all open evidence, then exits */
	private void exitApp() {
		List<String> changed = new ArrayList<>();
		for (String p : fqlite.forensics.Evidence.registered())
			for (fqlite.forensics.Evidence.Check c : fqlite.forensics.Evidence.close(p))
				if (!c.unchanged())
					changed.add(c.describe());
		if (!changed.isEmpty()) {
			Alert alert = new Alert(AlertType.WARNING);
			alert.setTitle("Evidence changed");
			alert.setHeaderText("Evidence files changed while FQLite had them open");
			alert.setContentText(String.join("\n", changed));
			alert.showAndWait();
		}
		Platform.exit();
		System.exit(0);
	}

	/** writes the manifest of an export (see Evidence#writeManifest) and logs it */
	private void writeExportManifest(String kind, NodeObject no, File target, Map<File, Long> before) {
		try {
			List<File> written = fqlite.forensics.Evidence.writtenSince(target.getParentFile(), before);
			if (written.isEmpty() && target.exists())
				written = List.of(target);
			// the chosen file first: the manifest is named after it
			List<File> ordered = new ArrayList<>();
			if (written.contains(target))
				ordered.add(target);
			for (File f : written)
				if (!f.equals(target))
					ordered.add(f);
			String db = no.job != null ? no.job.path : null;
			fqlite.forensics.Evidence.writeManifest(kind, no.name, db, ordered);
		} catch (Exception e) {
			AppLog.error("Export manifest failed: " + e.getMessage());
		}
	}

	public void closeAll() {

		TreeItem<NodeObject> root = tree.getRoot();
		List<String> closing = new ArrayList<>();
		for (TreeItem<NodeObject> node : root.getChildren())
			if (node.getValue() != null && node.getValue().job != null && node.getValue().tabletype == 99)
				closing.add(node.getValue().job.path);
		verifyEvidenceAsync(closing);

		this.tables.clear();

		for (TreeItem<NodeObject> node : root.getChildren()) {

			if (null != node.getValue()) {
				NodeObject no = node.getValue();
				if (null != no.job) {
					no.job.checkpointlist = null;
					//no.job.FileCache = null;
					if (no.job.bincache != null){
						no.job.bincache = null;
					}
					if (no.job.hexdumplist != null){
						no.job.hexdumplist.clear();
					}
					if (no.job.db != null)
						no.job.db.clear();
					if (no.job.freelistpages != null)
						no.job.freelistpages.clear();
					if (no.job.tasklist != null)
						no.job.tasklist.clear();
					if (no.job.guiroltab != null)
						no.job.guiroltab.clear();
					if (no.job.rol != null)
						no.job.rol = null;
					if (no.job.wal != null)
						no.job.wal = null;
					no.job = null;
				}
				no.tablePane = null;
				this.datasets.clear();
			}
			root.getChildren().removeAll();
			System.gc();

		}

		// remove all nodes -> simply create a new TreeView
		root.getChildren().clear();

		this.tables.clear();
		this.treeitems.clear();
		this.dbnames.clear();
		HEXVIEW.close();
		System.gc();


	}


	/**
	 * Start a data export.
	 */
	public void doExportDB() {
		NodeObject no = null;

		/* Do we really have a database node currently selected? */
		TreeItem<NodeObject> node = tree.getSelectionModel().getSelectedItem();
		if (node == null || node.getValue().isRoot) {
			return;
		} else if (null != node.getValue()) {
			no = node.getValue();
		}

		/* it is indeed a valid node (database, table, journal, WAL archive) -> begin with export */
		assert no != null;

		if(no.isTable)
		{
			// user has selected a table. Since we need the database node -> come on get it.
			javafx.scene.control.TreeItem<NodeObject> db = getDatabaseNode();
			no = db.getValue();
		}

		export_db(no);
	}

	/**
	 * Start a data export.
	 */
	public void doExport() {
		NodeObject no = null;

		/* Do we really have a database node currently selected? */
		TreeItem<NodeObject> node = tree.getSelectionModel().getSelectedItem();
		if (node == null || node.getValue().isRoot) {
			return;
		} else if (null != node.getValue()) {
			no = node.getValue();
		}

		/* it is indeed a valid node (database, table, journal, WAL archive) -> begin with export */
		export2csv(no);
	}

	/**
	 * The reworked new schema viewer.
	 * The schema is extracted from the internal SQLite database and
	 * a mermaid based html-page is created. The page is automatically
	 * displayed inside the standard browser.
	 *
	 */
	public void doAnalyzeSchema() {

		NodeObject no = null;

		/* Do we really have a database node currently selected? */
		TreeItem<NodeObject> node = getDatabaseNode();
		if (node == null || node.getValue().isRoot) {
			return;
		} else if (null != node.getValue()) {
			no = node.getValue();
		}

		/* it is indeed a valid node (database, table, journal, WAL archive) -> begin with export */
		assert no != null;

		File baseDir = new File(System.getProperty("user.home"), ".fqlite");
		String pfad = baseDir.getAbsolutePath() + FileSystems.getDefault().getSeparator() + "schema.html";

		String dbname = no.name;

		/* Check, if InMemory DB already exists */
		InMemoryDatabase mdb;
		if (DBManager.exists(dbname)) {
			mdb = DBManager.get(dbname);
		} else {
			// 1. load recovered data to Memory (SQLite in Memory DB)
			mdb = createInMemoryDB(node.getValue());
		}

		/* Now we need the SQLite-Schema */
		SchemaRetriever schemaRetriever = new SchemaRetriever(mdb.getConnectionObject());

		try {
			String schema = schemaRetriever.extractFullSchema(mdb.getConnectionObject());

			// 1st step: convert the SQL-Schema to Mermaid
			String mermaidCode = SchemaToMermaidConverter.convertToMermaid(schema);

			File base = new File(System.getProperty("user.home"), ".fqlite");
			String mmpath = base.getAbsolutePath() + File.separator + "mermaid.min.js";
			String pzpath = base.getAbsolutePath() + File.separator + "panzoom.min.js";

			File f = new File(mmpath);
			if (!f.exists()) {
				InputStream is = getClass().getResourceAsStream("/mermaid.min.js");
				Path target = Paths.get(mmpath);
				// Simple copy
				Files.copy(is, target, StandardCopyOption.REPLACE_EXISTING);

				InputStream is2 = getClass().getResourceAsStream("/panzoom.min.js");
				target = Paths.get(pzpath);

				Files.copy(is2, target, StandardCopyOption.REPLACE_EXISTING);
			}

			// Set paths to your local library files
			MermaidHTMLGenerator.setMermaidLibraryPath("./mermaid.min.js");
			MermaidHTMLGenerator.setPanzoomLibraryPath("./panzoom.min.js");

			// 2nd step: generate a local html-file
			MermaidHTMLGenerator.generateHTMLFile(mermaidCode, pfad);

			openInBrowser(pfad, gui.getHostServices());


		} catch (SQLException e) {
			throw new RuntimeException(e);
		} catch (IOException e) {
			throw new RuntimeException(e);
		}


	}

	/**
	 * Start a data export.
	 */
	public void doExportHTML() {
		NodeObject no = null;

		/* Do we really have a database node currently selected? */
		TreeItem<NodeObject> node = tree.getSelectionModel().getSelectedItem();
		if (node == null || node.getValue().isRoot) {
			return;
		} else if (null != node.getValue()) {
			no = node.getValue();
		}

		/* it is indeed a valid node (database, table, journal, WAL archive) -> begin with export */
		assert no != null;
		export_html(no);
	}

	/**
	 * Start a data export.
	 */
	public void doExportCASE() {
		NodeObject no = null;

		/* Do we really have a database node currently selected? */
		TreeItem<NodeObject> node = tree.getSelectionModel().getSelectedItem();
		if (node == null || node.getValue().isRoot) {
			return;
		} else if (null != node.getValue()) {
			no = node.getValue();
		}

		/* it is indeed a valid node (database, table, journal, WAL archive) -> begin with export */
		assert no != null;
		export_case(no);
	}



	/**
	 * Add a new table header to the database tree.
	 *
	 * @param job         the import thread
	 * @param tablename   table name
	 * @param columns     list of all columns
	 * @param columntypes list of SQL types
	 * @return tree path
	 */
	@SuppressWarnings({"unchecked", "rawtypes"})
	CompletableFuture<String> add_table(Job job, String tablename, List<String> columns, List<String> columntypes, List<String> PK, List<String> BoolColumns, List<String> sqltypes, boolean walnode,
										boolean rjnode, int db_object) {

		CompletableFuture<String> future = new CompletableFuture<>();

		NodeObject o = null;

		Path p = Paths.get(job.path);

		FQTableView<Object> table = new FQTableView<>(tablename, p.getFileName().toString(), job, columns, columntypes, sqltypes);
		table.source = walnode ? 1 : (rjnode ? 2 : 0);
		installVersionHighlighting(table);

		table.getSelectionModel().setCellSelectionEnabled(true);


		table.getSelectionModel().setSelectionMode(
				SelectionMode.MULTIPLE
				//SelectionMode.SINGLE
		);


		Image img = new Image(Objects.requireNonNull(GUI.class.getResource("/green_info24.png")).toExternalForm());
		ImageView view = new ImageView(img);


		// normal table?
		if (!walnode) {
			//yes
			//add the standard columns (index 0 <>'line number', 2 <> 'status',3 <> 'offset' - '1' <>is the table name
			TableColumn numbercolumn = new TableColumn<>(Global.col_no);
			numbercolumn.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> {
				return new SimpleStringProperty(param.getValue().get(0).toString());               //line number index
			});

			numbercolumn.setStyle("-fx-text-fill: gray;-fx-alignment: TOP-RIGHT;");

			TableColumn pllcolumn = new TableColumn<>(Global.col_pll);
			pllcolumn.setCellFactory(TooltippedTableCell.forTableColumn(tablename, job, this.stage));
			pllcolumn.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> new SimpleStringProperty(param.getValue().get(2).toString()));

			pllcolumn.setStyle("-fx-text-fill: gray;-fx-alignment: TOP-RIGHT;");

			TableColumn hlcolumn = new TableColumn<>(Global.col_rowid);
			hlcolumn.setCellFactory(TooltippedTableCell.forTableColumn(tablename, job, this.stage));
			hlcolumn.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> new SimpleStringProperty(param.getValue().get(3).toString()));

			hlcolumn.setStyle("-fx-text-fill: gray;-fx-alignment: TOP-RIGHT;");

			Label statusLabel = new Label(Global.STATUS_CLOMUN);

			statusLabel.setTooltip(new Tooltip("indicates if data record is deleted or not"));
			TableColumn statuscolumn = new TableColumn<>();
			statuscolumn.setGraphic(statusLabel);
			statuscolumn.setCellFactory(TooltippedTableCell.forTableColumn(tablename, job, this.stage));
			statuscolumn.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> new SimpleStringProperty(param.getValue().get(4).toString()));
			statuscolumn.setGraphic(view);
			statuscolumn.setStyle("-fx-text-fill: gray;-fx-alignment: TOP-RIGHT;");


			TableColumn offsetcolumn = new TableColumn<>(Global.col_offset);
			offsetcolumn.setCellFactory(TooltippedTableCell.forTableColumn(tablename, job, this.stage));
			offsetcolumn.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> new SimpleStringProperty(param.getValue().get(5).toString()));

			offsetcolumn.setStyle("-fx-text-fill: gray;-fx-alignment: TOP-RIGHT;");

			//[no,pll,hl,tabname,status,...]
			table.getColumns().addAll(numbercolumn, statuscolumn, offsetcolumn, pllcolumn, hlcolumn);

		} else {
			/*
			 * Attention: Table is a WAL-Table and has some extra columns !!!
			 */

			//add the standard columns (index 0 <>'line number', 2 <> 'status',3 <> 'offset' - '1' <>is the table name
			TableColumn numbercolumn = new TableColumn<>(Global.col_no);
			numbercolumn.setComparator(new CustomComparator());
			numbercolumn.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> {
				return new SimpleStringProperty(param.getValue().get(0).toString());               //line number index
			});
			numbercolumn.setStyle("-fx-text-fill: gray;-fx-alignment: TOP-RIGHT;");


			TableColumn pllcolumn = new TableColumn<>(Global.col_pll);
			pllcolumn.setCellFactory(TooltippedTableCell.forTableColumn(tablename, job, this.stage));
			pllcolumn.setComparator(new CustomComparator());
			pllcolumn.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> new SimpleStringProperty(param.getValue().get(2).toString()));
			pllcolumn.setStyle("-fx-text-fill: gray;-fx-alignment: TOP-RIGHT;");


			TableColumn rowidcolumn = new TableColumn<>(Global.col_rowid);
			rowidcolumn.setCellFactory(TooltippedTableCell.forTableColumn(tablename, job, this.stage));
			rowidcolumn.setComparator(new CustomComparator());
			rowidcolumn.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> new SimpleStringProperty(param.getValue().get(3).toString()));
			rowidcolumn.setStyle("-fx-text-fill: gray;-fx-alignment: TOP-RIGHT;");


			Label statusLabel = new Label(Global.STATUS_CLOMUN);
			statusLabel.setTooltip(new Tooltip("indicates if data record is deleted or not"));
			TableColumn statuscolumn = new TableColumn<>();
			statuscolumn.setGraphic(statusLabel);
			statuscolumn.setCellFactory(TooltippedTableCell.forTableColumn(tablename, job, this.stage));
			statuscolumn.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> new SimpleStringProperty(param.getValue().get(4).toString()));
			statuscolumn.setGraphic(view);

			TableColumn offsetcolumn = new TableColumn<>(Global.col_offset);
			offsetcolumn.setComparator(new CustomComparator());
			offsetcolumn.setCellFactory(TooltippedTableCell.forTableColumn(tablename, job, this.stage));
			offsetcolumn.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> new SimpleStringProperty(param.getValue().get(5).toString()));
			offsetcolumn.setStyle("-fx-text-fill: gray;-fx-alignment: TOP-RIGHT;");

			//[no,pll,hl,tabname,status,...]
			table.getColumns().addAll(numbercolumn, statuscolumn, offsetcolumn, pllcolumn, rowidcolumn);


		}    // end of else (walnode = true)


		/*
		 * ADD TABLE COLUMNS DYNAMICALLY
		 */


		for (int i = 0; i < columns.size(); i++) {
			String colname = columns.get(i);
			final int j = i + 6;
			TableColumn col = new TableColumn(colname);
			col.setCellFactory(TooltippedTableCell.forTableColumn(tablename, job, this.stage));
			col.setComparator(new CustomComparator());


			col.setCellValueFactory((Callback<CellDataFeatures<ObservableList, String>, ObservableValue<String>>) param -> {

				if (param.getValue().size() <= j)
					return new SimpleStringProperty("");
				Object o1 = param.getValue().get(j);
				if (null != o1)
					return new SimpleStringProperty(o1.toString());
				else
					return new SimpleStringProperty("");


			});


			if (columntypes.size() > i && !columntypes.get(i).equals("BLOB") && !columntypes.get(i).equals("TEXT") && !columntypes.get(i).startsWith("VARCHAR") && !columntypes.get(i).contains("CHARACTER") && !columntypes.get(i).contains("NCHAR")) {
				col.setStyle("-fx-alignment: TOP-RIGHT;");
			} else {
				if (columntypes.size() > i)
					col.setStyle("-fx-alignment: TOP-LEFT;");
			}

			/* add icon to PRIMARYKEY columns */
			if (null != PK) {
				if (PK.contains(colname)) {
					img = new Image(Objects.requireNonNull(GUI.class.getResource("/key-icon.png")).toExternalForm());
					view = new ImageView(img);
					col.setGraphic(view);
				}
			}

			if (colname.equals(Global.col_salt2) || colname.equals(Global.col_salt1) ||
				colname.equals(Global.col_walframe) || colname.equals(Global.col_dbpage) || colname.equals(Global.col_commit)) {
				col.setStyle("-fx-text-fill: gray;-fx-alignment: TOP-RIGHT;");


			}


			table.getColumns().add(col);
		}


		VBox tablePane = new VBox();


		Image img2 = new Image(Objects.requireNonNull(GUI.class.getResource("/green_cancel24.png")).toExternalForm());

		ImageView view2 = new ImageView(img2);

		Button clearFilter = new Button();
		clearFilter.setGraphic(view2);
		view2.setFitHeight(14);
		view2.setFitWidth(14);
		view2.preserveRatioProperty();
		clearFilter.setGraphic(view2);
		clearFilter.setTooltip(new Tooltip("set back filter"));

		ComboBox<String> columnselection = new ComboBox<>();

		columnselection.getItems().add("All Columns (Filter) -> ");
		columnselection.getItems().add(Global.col_no);
		columnselection.getItems().add(Global.col_status);
		columnselection.getItems().add(Global.col_offset);
		columnselection.getItems().add(Global.col_pll);
		columnselection.getItems().add(Global.col_rowid);


		for (String choice : columns) {
			if (choice != null)
				columnselection.getItems().add(choice);
		}

		// Select All Columns as default
		columnselection.getSelectionModel().select(0);

		TextField filter = new TextField();
		filter.setPrefWidth(300);

		HBox filterpane = new HBox();
		filterpane.getChildren().add(0, columnselection);
		filterpane.getChildren().add(1, filter);
		filterpane.getChildren().add(2, clearFilter);


		tablePane.getChildren().add(filterpane);
		tablePane.getChildren().add(table);
		table.setPrefHeight(4000);
		VBox.setVgrow(table, Priority.ALWAYS);
		Label l = new Label("Table: " + tablename);
		tablePane.getChildren().add(l);

		if (walnode)
			o = new NodeObject(tablename, tablePane, columns.size(), FileType.WriteAheadLog, db_object, true); // wal file
		if (rjnode)
			o = new NodeObject(tablename, tablePane, columns.size(), FileType.RollbackJournalLog, db_object, true); // rollback																									// journal file
		if (!walnode && !rjnode)
			o = new NodeObject(tablename, tablePane, columns.size(), FileType.SQLiteDB, db_object, true); // normal db

		o.job = job;
		TreeItem<NodeObject> dmtn = new TreeItem<>(o);
		dmtn.setExpanded(true);


		String icon = switch (o.tabletype) {
			case 0 -> "table_icon_empty";
			case 1 -> "table-key-icon-reddot";
			case 99 -> "gray_database24";
			case 100 -> "journal-icon";
			case 101 -> "wal-icon";
			default -> null;
		};

		ImageView iv = (icon == null) ? new ImageView()
				: loadIcon(icon, o.tabletype == 99 ? 24 : 16);
		dmtn.setGraphic(iv);


		if (walnode) {
			Platform.runLater(() -> {

				/* WAL-tree node - add child node of table */
				walNode.getChildren().add(dmtn);
				String tp = null;
				tp = getPath(dmtn);
				future.complete(tp);

				// save assignment between the tree item's path and a tree item
				treeitems.put(tp, dmtn);
				tables.put(tp, tablePane);
				future.complete(tp);
			});
		} else if (rjnode) {

			Platform.runLater(() -> {

				/* Rollback Journal */
				rjNode.getChildren().add(dmtn);
				String tp = null;
				tp = getPath(dmtn);

				// save assignment between the tree item's path and a tree item
				treeitems.put(tp, dmtn);
				tables.put(tp, tablePane);
				future.complete(tp);
			});
		} else {
			/* main db */
			Platform.runLater(() -> {
				job.getTreeItem().getChildren().add(dmtn);
				String tp = null;
				tp = getPath(dmtn);
				// save assignment between the tree item's path and a tree item
				treeitems.put(tp, dmtn);
				tables.put(tp, tablePane);
				future.complete(tp);
			});

		}



		table.setOnKeyPressed(event -> {
			if (!table.getSelectionModel().isEmpty()) {
				KeyCodeCombination copylineCombination = new KeyCodeCombination(KeyCode.L, KeyCombination.SHORTCUT_DOWN);
				KeyCodeCombination copycellCombination = new KeyCodeCombination(KeyCode.C, KeyCombination.SHORTCUT_DOWN);

				if (copylineCombination.match(event)) {
					copyLineAction(table);
					event.consume();
				} else if (copycellCombination.match(event)) {
					copyCellAction(table);
					event.consume();
				}


				// get detailed position (requires active selection of a cell)
				TablePosition pos = table.getFocusModel().getFocusedCell();
				int row = pos.getRow();
				int colIndex = pos.getColumn();

				// retrieve complete row form currently selected table cell
				ObservableList<String> rowData = (ObservableList<String>) table.getItems().get(row);
				String firstCellValue = rowData.getFirst();

				int delta;
				int baseCol = fqlite.ui.DerivedColumns.baseIndex(table, colIndex);
				if (baseCol < 0) {
					showDerivedCell(pos.getTableColumn(), rowData);
				} else if (table.sqltypes != null) {
					delta = fqlite.ui.DerivedColumns.baseCount(table) - table.sqltypes.size();
					if (baseCol >= delta) {
						String type = table.sqltypes.get(baseCol - delta);
						updateHexDump(Integer.parseInt(firstCellValue) - 1, baseCol, job, tablename, type, rowData);
					} else
						updateStandardColumns(pos, delta);
				} else if (tablename.equals("sqlite_master")) {
					updateHexDump(Integer.parseInt(firstCellValue) - 1, colIndex, job, tablename, "TEXT", rowData);
				} else {
					btnBinViewer.setDisable(true);
					updateStandardColumns(pos, 0);
				}

			}
		});


		table.setOnMouseClicked(event -> {

			ContextMenu tcm = createContextMenu(CtxTypes.TABLE, tablename, table, job);

			//System.out.println("Quelle : " + event.getTarget());
			if (event.getTarget().toString().startsWith("TableColumnHeader"))
				return;

			int row = -1;
			TablePosition pos = null;
			try {
				pos = table.getSelectionModel().getSelectedCells().get(0);
				row = pos.getRow();

			} catch (Exception err) {
				return;
			}


			// Item here is the table view type:
			Object item = table.getItems().get(row);


			if (event.getButton() == MouseButton.SECONDARY) {

				tcm.show(table.getScene().getWindow(), event.getScreenX(), event.getScreenY());
				return;
			}


			TableColumn col = pos.getTableColumn();

			if (col == null)
				return;

			// this gives the value in the selected cell:
			Object data = col.getCellObservableValue(item).getValue();

			// get the relative virtual address (offset) from the table
			TableColumn toff = table.getColumns().get(2);

			// get the actual value of the currently selected cell
			ObservableValue off = toff.getCellObservableValue(row);


			if (col.getText().equals(Global.col_offset)) {
				// get currently selected database
				NodeObject no = getSelectedNode();

				String model = null;

				if (no.type == FileType.SQLiteDB)
					model = no.job.path;
				else if (no.type == FileType.WriteAheadLog)
					model = no.job.wal.path;
				else if (no.type == FileType.RollbackJournalLog)
					model = no.job.rol.path;


				long position = -1;
				try {
					position = Long.parseLong((String) data);
					if (event.getClickCount() == 2)
						HEXVIEW.go2(model, position);

				} catch (Exception err) {
					AppLog.error(err.getMessage());
				}


			} else  //another column was clicked
			{
				boolean doubleclicked = false;

				if (event.getButton().equals(MouseButton.PRIMARY)) {
					if (event.getClickCount() == 2) {
						doubleclicked = true;
					}
				}

				if (data != null) {

					// get detailed position (requires active selection of a cell)
					TablePosition cpos = table.getFocusModel().getFocusedCell();
					int crow = cpos.getRow();
					int colIndex = cpos.getColumn();

					// retrieve complete row form currently selected table cell
					ObservableList<String> rowData = (ObservableList<String>) table.getItems().get(crow);
					String firstCellValue = rowData.getFirst();

					int delta;
					int baseCol = fqlite.ui.DerivedColumns.baseIndex(table, colIndex);
					if (baseCol < 0) {
						showDerivedCell(cpos.getTableColumn(), rowData);
					} else if (table.sqltypes != null) {
						delta = fqlite.ui.DerivedColumns.baseCount(table) - table.sqltypes.size();
						if (baseCol >= delta) {
							String type = table.sqltypes.get(baseCol - delta);
							updateHexDump(Integer.parseInt(firstCellValue) - 1, baseCol, job, tablename, type, rowData);
						} else
							updateStandardColumns(cpos, delta);
					} else if (tablename.equals("sqlite_master")) {
						updateHexDump(Integer.parseInt(firstCellValue) - 1, colIndex, job, tablename, "TEXT", rowData);
					} else {
						btnBinViewer.setDisable(true);
						updateStandardColumns(cpos, 0);
					}


				}


				if (data != null && doubleclicked) {

					String cellvalue = (String) data;
					/* Has the user double-clicked on a BLOB column? */
					if (cellvalue.startsWith("[BLOB")) {
						int from = cellvalue.indexOf("BLOB-");
						int to = cellvalue.indexOf("]");
						String blobcolidx = cellvalue.substring(from + 5, to);

						String key = off.getValue() + "-" + blobcolidx;
						BLOBElement e = job.bincache.get(key);
						if (e == null)
							return;
						BLOBTYPE type = e.type;
						/* Core Data value stored in an external file: open that file */
						if (type == BLOBTYPE.COREDATA_EXT) {
							openCoreDataExternal(job, e.binary, table.dbname + "_" + off.getValue() + "-" + blobcolidx);
							return;
						}
						if (fqlite.blob.Codecs.detect(e.binary) != null || fqlite.blob.TypedStream.isTypedStream(e.binary)
								|| type == BLOBTYPE.PLIST || type == BLOBTYPE.JSONB || type == BLOBTYPE.SENDBIRD
								|| type == BLOBTYPE.CHROMIUM || type == BLOBTYPE.DPAPI) {
							BinViewer.openBytes(e.binary, table.tablename + " " + col.getText() + " (offset " + off.getValue() + ")");
							return;
						}

						/* note: there are only a few supported file formats at the moment */

						/* Is the BLOB a PDF? */
						if (type == BLOBTYPE.PDF) {

							Platform.runLater(() -> {

								String path = GUI.baseDir + Global.separator + table.dbname + "_" + off.getValue() + "-" + blobcolidx + "." + "pdf";
								String uri = "file:" + Global.separator + Global.separator + GUI.baseDir + Global.separator + table.dbname + "_" + off.getValue() + "-" + blobcolidx + "." + "pdf";

								try {
									BufferedOutputStream buffer = new BufferedOutputStream(new FileOutputStream(path));
									buffer.write(e.content());
									buffer.close();
									/* open the PDF-file by using our internal viewer */
									getHostServices().showDocument(uri);
								} catch (Exception err) {
									// simply do nothing, if opening the viewer fails
								}

							});


						}
						/* picture, video or audio: open with the viewer of the operating system */
						if (type.extension.length() > 1 && !type.extension.equals(".bin") && type != BLOBTYPE.PDF
								&& type != BLOBTYPE.PLIST && type != BLOBTYPE.GZIP && type != BLOBTYPE.AVRO) {
							String extension = type.extension.substring(1);

							String uri = "file:" + Global.separator + Global.separator + GUI.baseDir + Global.separator + table.dbname + "_" + off.getValue() + "-" + blobcolidx + "." + extension;
							String path = GUI.baseDir + Global.separator + table.dbname + "_" + off.getValue() + "-" + blobcolidx + "." + extension;

							try {
								/* before we can open it, we need to create a file on the file system for the BLOB */
								BufferedOutputStream buffer = new BufferedOutputStream(new FileOutputStream(path));
								buffer.write(e.content());
								buffer.close();
								/* open picture with the default viewer from the operating system associated with this file extension*/
								getHostServices().showDocument(uri);
							} catch (Exception err) {
								AppLog.error(err.getMessage());
							}
						}
					}

				}

			}

		});

		return future;
	}

	/**
	 * Opens the file a Core Data value points to ({@code .<store>_SUPPORT/_EXTERNAL_DATA/<UUID>}):
	 * pictures, video, audio and PDF with the viewer of the operating system (on a copy in the
	 * working directory, the evidence file stays untouched), anything else in the BLOB viewer.
	 */
	private void openCoreDataExternal(Job job, byte[] ref, String name) {
		java.io.File f = fqlite.blob.CoreData.externalFile(job.path, ref);
		if (f == null || !f.isFile()) {
			Alert alert = new Alert(AlertType.INFORMATION);
			alert.setTitle("Core Data external file");
			alert.setHeaderText("The value is stored outside the database (Core Data external storage).");
			alert.setContentText("File not found:\n" + (f == null ? fqlite.blob.CoreData.externalUuid(ref) : f.getAbsolutePath()));
			alert.showAndWait();
			return;
		}
		try {
			byte[] data = Files.readAllBytes(f.toPath());
			BinaryFormatDetector.BinaryFormat bf = BinaryFormatDetector.detect(data);
			if (BinaryFormatDetector.isMedia(bf) || bf == BinaryFormatDetector.BinaryFormat.PDF) {
				BLOBTYPE t = bf == BinaryFormatDetector.BinaryFormat.JPEG ? BLOBTYPE.JPG : BLOBTYPE.valueOf(bf.name());
				Path copy = baseDir.toPath().resolve(name.replaceAll("[/\\\\]", "_") + t.extension);
				Files.write(copy, data);
				getHostServices().showDocument(copy.toUri().toString());
			} else {
				BinViewer.openBytes(data, f.getName() + " (Core Data external file)");
			}
		} catch (java.io.IOException ex) {
			AppLog.error("Core Data external file " + f + ": " + ex.getMessage());
		}
	}

	/** a cell of a decoded (derived) column: hex pane shows the source value, badge its format */
	@SuppressWarnings("rawtypes")
	private void showDerivedCell(TableColumn col, ObservableList<String> rowData) {
		Object src = col == null ? null : col.getProperties().get("fqlite.source");
		NodeObject no = null;
		try {
			no = getSelectedNode();
		} catch (Exception e) {
			// no selection
		}
		Job j = no == null ? null : no.job;
		byte[] b = src instanceof TableColumn sc ? fqlite.ui.DerivedColumns.cellBytes(j, sc, rowData) : null;
		Platform.runLater(() -> {
			hexDumpArea.getChildren().clear();
			if (b != null) {
				currently_selected_hex = b;
				int n = Math.min(b.length, Limits.HEX_PREVIEW_BYTES);
				Text content = new Text(HexDump.dump(b, 0, n, 0) + (b.length > n ? (b.length - n) + " bytes more... " : ""));
				content.setFont(Font.font("Monospaced", Limits.MONO_FONT_SIZE));
				content.setFill(javafx.scene.paint.Color.web((currentTheme == Theme.DARK) ? DARK.textArea() : LIGHT.textArea()));
				hexDumpArea.getChildren().add(content);
				btnBinViewer.setDisable(false);
			}
			formatBadge.setText("DECODED");
			formatBadge.setTooltip(new Tooltip("Column computed from \"" + (src instanceof TableColumn sc ? sc.getText() : "?")
					+ "\" (view only). The hex pane shows the source value."));
			formatBadge.setStyle("-fx-background-color: #2f5d8a; -fx-text-fill: #ffffff; -fx-background-radius: 4; -fx-padding: 3 10 3 10;");
		});
	}

	public void updateStandardColumns(TablePosition pos, int delta) {
		if (pos.getColumn() < delta) {

			switch (pos.getColumn()) {

				case 0:
					updateFormatBadge("INT");
					break;
				case 1:
					updateFormatBadge("TEXT");
					break;
				case 2:
					updateFormatBadge("INT");
					break;
				case 3:
					updateFormatBadge("TEXT");
					break;
				case 4:
					updateFormatBadge("INT");
					break;

			}

		}

		Platform.runLater(() -> {
			hexDumpArea.getChildren().clear();
		});

	}


	@SuppressWarnings({"rawtypes", "unchecked"})
	private ContextMenu createContextMenu(CtxTypes type, String tablename, FQTableView table, Job job) {

		final ContextMenu contextMenu = new ContextMenu();
		FQTableView mytable = table;

		// copy a single table line
		MenuItem mntcopyline = new MenuItem("Copy Line(s)");
		String s = Objects.requireNonNull(GUI.class.getResource("/edit-copy.png")).toExternalForm();
		ImageView iv = new ImageView(s);

		KeyCodeCombination copylineCombination = new KeyCodeCombination(KeyCode.L, KeyCombination.SHORTCUT_DOWN);
		KeyCodeCombination copycellCombination = new KeyCodeCombination(KeyCode.C, KeyCombination.SHORTCUT_DOWN);

		mntcopyline.setAccelerator(copylineCombination);
		mntcopyline.setGraphic(iv);
		mntcopyline.setOnAction(e -> {
					copyLineAction(mytable);
					e.consume();
				}
		);


		// copy the complete table line (with all cells)
		MenuItem mntcopycell = new MenuItem("Copy Cell");
		s = Objects.requireNonNull(GUI.class.getResource("/edit-copy.png")).toExternalForm();
		iv = new ImageView(s);
		mntcopycell.setGraphic(iv);
		mntcopycell.setAccelerator(copycellCombination);

		mntcopycell.setOnAction(e -> {
					copyCellAction(mytable);
					e.consume();
				}
		);


		SeparatorMenuItem sepA = new SeparatorMenuItem();

		s = Objects.requireNonNull(GUI.class.getResource("/edit-find.png")).toExternalForm();
		iv = new ImageView(s);

		MenuItem location = new MenuItem("Show Location (with openstreetmap.org))");
		location.setDisable(true);


		ObservableList<TablePosition> selection = mytable.getSelectionModel().getSelectedCells();
		// nothing selected -> leave copy action
		if (!selection.isEmpty()) {

			// where am I?
			TablePosition tp = selection.get(0);
			int row = tp.getRow();
			int col = tp.getColumn();
			System.out.println(col);
			if(col+1 < table.getColumns().size()) {
				TableColumn tc = (TableColumn) table.getColumns().get(col);
				ObservableValue observableValue = tc.getCellObservableValue(row);
				String cellvalue1 = (String) observableValue.getValue();
				TableColumn tc2 = (TableColumn) table.getColumns().get(col + 1);
				ObservableValue observableValue2 = tc2.getCellObservableValue(row);
				String cellvalue2 = (String) observableValue2.getValue();

				String lat = cellvalue1.replace(",", ".");
				String lon = cellvalue2.replace(",", ".");

				if (GPSParser.looksLikeLatitude(lat) && GPSParser.looksLikeLongitude(lon)) {
					location.setDisable(false);
				} else
					location.setDisable(true);

				location.setOnAction(e -> {

					try {

						if (GPSParser.looksLikeLatitude(lat) && GPSParser.looksLikeLongitude(lon)) {
							GeoCoordinate coo = GPSParser.parseLatLonPair(lat + "," + lon);
							//System.out.println(" Coordinates: " + coo.getLatitude() + " " + coo.getLongitude());
							showLocation(coo.getLatitude(), coo.getLongitude());
						}


					} catch (Exception err) {
						Alert alert = new Alert(AlertType.ERROR);
						alert.setTitle("Error");
						alert.setContentText("No valid gps coordinates.");
						alert.showAndWait();
					}

				});

			}



		}

		contextMenu.getItems().addAll(mntcopyline, mntcopycell , sepA, location);

		// older version / deleted row: jump to the current (or newer) version of the row
		MenuItem versionItem = versionMenuItem(mytable, selection);
		if (versionItem != null)
			contextMenu.getItems().addAll(new SeparatorMenuItem(), versionItem);
		MenuItem historyItem = rowHistoryMenuItem(mytable, selection);
		if (historyItem != null) {
			if (versionItem == null)
				contextMenu.getItems().add(new SeparatorMenuItem());
			contextMenu.getItems().add(historyItem);
		}
		MenuItem classItem = classificationMenuItem(mytable, selection);
		if (classItem != null) {
			if (versionItem == null && historyItem == null)
				contextMenu.getItems().add(new SeparatorMenuItem());
			contextMenu.getItems().add(classItem);
		}
		if (!selection.isEmpty() && selection.get(0).getTableColumn() != null
				&& (fqlite.ui.DerivedColumns.isDerived(selection.get(0).getTableColumn())
						|| fqlite.ui.DerivedColumns.baseIndex(mytable, selection.get(0).getColumn()) >= 5))
			contextMenu.getItems().addAll(fqlite.ui.DerivedColumns.menuItems(stage, mytable, job, selection.get(0).getTableColumn()));

		return contextMenu;
	}

	// ------------------------------------------------------------------ row versions (NIST SFT-AO-04/05)

	/** "Row history (rowid N)..." for a row whose rowid is known (or linked by "of rowid N") */
	private MenuItem rowHistoryMenuItem(FQTableView table, ObservableList<TablePosition> selection) {
		if (selection == null || selection.isEmpty() || table.job == null)
			return null;
		int r = selection.get(0).getRow();
		if (r < 0 || r >= table.getItems().size() || !(table.getItems().get(r) instanceof List<?> row))
			return null;
		@SuppressWarnings("unchecked")
		List<String> rr = (List<String>) row;
		long rowid = fqlite.forensics.RowHistory.rowidOf(rr);
		if (rowid <= 0)
			return null;
		MenuItem mi = new MenuItem("Row history (rowid " + rowid + ")...");
		mi.setOnAction(e -> new fqlite.ui.RowHistoryWindow(this, table.job, table.tablename, rowid).show());
		return mi;
	}

	/** the databases currently open (database nodes of the tree) with their display names */
	public List<fqlite.forensics.CaseSearch.Target> openDatabases() {
		List<fqlite.forensics.CaseSearch.Target> l = new ArrayList<>();
		for (TreeItem<NodeObject> n : tree.getRoot().getChildren())
			if (n.getValue() != null && n.getValue().tabletype == 99 && n.getValue().job != null)
				l.add(new fqlite.forensics.CaseSearch.Target(n.getValue().job, n.getValue().name));
		return l;
	}

	/** opens a database of a case (FX thread); returns its job, or null if it was not opened */
	public Job openForCase(File f) {
		List<String> before = new ArrayList<>();
		for (fqlite.forensics.CaseSearch.Target t : openDatabases())
			before.add(t.job().path);
		open_db(f);
		for (fqlite.forensics.CaseSearch.Target t : openDatabases())
			if (!before.contains(t.job().path) && new File(t.job().path).getAbsolutePath().equals(f.getAbsolutePath()))
				return t.job();
		return null;
	}

	/** the job of the database selected in the tree (or the only open database) */
	public Job selectedJob() {
		TreeItem<NodeObject> db = tree.getSelectionModel().getSelectedItem() == null ? null : getDatabaseNode();
		if (db != null && db.getValue() != null && db.getValue().job != null)
			return db.getValue().job;
		List<fqlite.forensics.CaseSearch.Target> open = openDatabases();
		return open.size() == 1 ? open.get(0).job() : null;
	}

	private void showForensicsWindow() {
		Job job = selectedJob();
		if (job == null) {
			Alert alert = new Alert(AlertType.INFORMATION);
			alert.setTitle("Forensic analysis");
			alert.setHeaderText(null);
			alert.setContentText("Please select a database in the tree first.");
			alert.showAndWait();
			return;
		}
		new fqlite.ui.ForensicsWindow(this, job).show();
	}

	/**
	 * Shows a result row in its table view: sourceKind 0 = database, 1 = WAL, 2 = rollback journal.
	 * The row is found by identity, otherwise by rowid and offset.
	 */
	public void navigateToRow(Job job, int sourceKind, String table, List<String> row) {
		if (job == null)
			return;
		TreeItem<NodeObject> parent = sourceKind == 1 ? job.walNode : sourceKind == 2 ? job.rjNode : job.getTreeItem();
		if (parent == null)
			return;
		TreeItem<NodeObject> node = null;
		for (TreeItem<NodeObject> c : parent.getChildren())
			if (c.getValue() != null && table.equals(c.getValue().name)) {
				node = c;
				break;
			}
		if (node == null || node.getValue().tablePane == null)
			return;
		FQTableView target = null;
		for (javafx.scene.Node n : node.getValue().tablePane.getChildren())
			if (n instanceof FQTableView<?> t)
				target = t;
		if (target == null)
			return;
		int idx = -1;
		ObservableList<?> items = target.getItems();
		for (int i = 0; i < items.size() && idx < 0; i++)
			if (items.get(i) == row)
				idx = i;
		if (idx < 0 && row != null) {
			String rid = fqlite.forensics.RowLayout.rowid(row), off = fqlite.forensics.RowLayout.offset(row);
			for (int i = 0; i < items.size() && idx < 0; i++)
				if (items.get(i) instanceof List<?> l) {
					@SuppressWarnings("unchecked")
					List<String> x = (List<String>) l;
					if (java.util.Objects.equals(fqlite.forensics.RowLayout.rowid(x), rid)
							&& java.util.Objects.equals(fqlite.forensics.RowLayout.offset(x), off))
						idx = i;
				}
		}
		tree.getSelectionModel().select(node);
		final FQTableView tbl = target;
		final int i = idx;
		stage.toFront();
		Platform.runLater(() -> {
			if (i >= 0) {
				tbl.scrollTo(Math.max(0, i - 2));
				tbl.getSelectionModel().clearSelection();
				tbl.getSelectionModel().select(i);
			}
			tbl.requestFocus();
		});
	}

	public Stage getStage() {
		return stage;
	}

	/** opens the hex viewer at a file offset */
	public void showInHexViewer(String path, long offset) {
		try {
			HEXVIEW.go2(path, offset);
		} catch (Exception e) {
			AppLog.error(e.getMessage());
		}
	}

	private void showAuditWindow() {
		Job job = selectedJob();
		if (job == null) {
			Alert alert = new Alert(AlertType.INFORMATION);
			alert.setTitle("Audit report");
			alert.setHeaderText(null);
			alert.setContentText("Please select a database in the tree first.");
			alert.showAndWait();
			return;
		}
		new fqlite.ui.AuditWindow(this, job).show();
	}

	/** context menu: class and confidence of a recovered record */
	@SuppressWarnings("rawtypes")
	private MenuItem classificationMenuItem(FQTableView table, ObservableList<TablePosition> selection) {
		if (table == null || table.job == null || table.source != 0 || selection == null || selection.isEmpty())
			return null;
		Object item = table.getItems().get(selection.get(0).getRow());
		if (!(item instanceof List<?> l))
			return null;
		@SuppressWarnings("unchecked")
		List<String> row = (List<String>) l;
		String st = fqlite.forensics.RowLayout.status(row);
		if (st == null)
			return null;
		MenuItem mi = new MenuItem("Classification and confidence...");
		mi.setOnAction(e -> {
			fqlite.forensics.RecordClassifier.Result r = fqlite.forensics.RecordClassifier.classifyRow(table.job, table.tablename, row);
			Alert a = new Alert(AlertType.INFORMATION);
			a.setTitle("Recovered record");
			if (r == null) {
				a.setHeaderText("Regular record");
				a.setContentText("This is a live record of the table (referenced by the b-tree).");
			} else {
				a.setHeaderText(r.kind().label + " \u2014 confidence " + r.confidence().label + " (" + r.score() + "/100)");
				a.setContentText("Found in: " + r.foundIn() + ", " + r.location() + "\n\n\u2022 " + r.reasons().replace("; ", "\n\u2022 "));
			}
			a.getDialogPane().setMinWidth(560);
			a.showAndWait();
		});
		return mi;
	}

	public MenuBar getMenuBar() {
		return menuBar;
	}

	/** the root of the database tree (for the command palette) */
	public TreeItem<NodeObject> getTreeRoot() {
		return tree == null ? null : tree.getRoot();
	}

	/** selects a node of the database tree and brings the main window to the front */
	public void selectTreeItem(TreeItem<NodeObject> item) {
		if (tree == null || item == null)
			return;
		for (TreeItem<NodeObject> p = item.getParent(); p != null; p = p.getParent())
			p.setExpanded(true);
		tree.getSelectionModel().select(item);
		int row = tree.getRow(item);
		if (row >= 0)
			tree.scrollTo(Math.max(0, row - 3));
		stage.toFront();
	}

	private static final javafx.css.PseudoClass PC_OLD_VERSION = javafx.css.PseudoClass.getPseudoClass("fq-old-version");
	private static final javafx.css.PseudoClass PC_DELETED = javafx.css.PseudoClass.getPseudoClass("fq-deleted");

	/** translucent tints: readable on the light and on the dark theme */
	private static final String VERSION_CSS = "data:text/css;base64," + Base64.getEncoder().encodeToString((
			".table-row-cell:fq-old-version { -fx-background-color: -fx-table-cell-border-color, rgba(245,158,11,0.30); -fx-background-insets: 0, 0 0 1 0; }\n"
			+ ".table-row-cell:fq-deleted { -fx-background-color: -fx-table-cell-border-color, rgba(220,38,38,0.20); -fx-background-insets: 0, 0 0 1 0; }\n")
			.getBytes(java.nio.charset.StandardCharsets.UTF_8));

	/**
	 * Version state of a table row [no, table, pll, rowid, status, offset, ...]:
	 * 1 = older version (flag "\u21BB ..." in the _PLL column), 2 = deleted (status D/F or flag
	 * "\u2717 deleted ..."), 0 = otherwise.
	 */
	static int versionState(List<?> row) {
		if (row == null || row.size() < 5)
			return 0;
		String pll = String.valueOf(row.get(2));
		String st = String.valueOf(row.get(4)).trim();
		if (pll.contains("\u21BB"))
			return 1;
		if (pll.contains("\u2717") || st.equals(Global.DELETED_RECORD_IN_PAGE) || st.equals(Global.FREELIST_ENTRY))
			return 2;
		return 0;
	}

	/** colours rows with older versions (amber) and deleted records (red) */
	private void installVersionHighlighting(FQTableView<Object> table) {
		table.getStylesheets().add(VERSION_CSS);
		table.setRowFactory(tv -> new TableRow<Object>() {
			@Override
			protected void updateItem(Object item, boolean empty) {
				super.updateItem(item, empty);
				refreshVersionState(this);
			}

			@Override
			public void updateSelected(boolean selected) {
				super.updateSelected(selected);
				refreshVersionState(this);
			}
		});
	}

	private static void refreshVersionState(TableRow<?> row) {
		int s = (row.isEmpty() || !(row.getItem() instanceof List<?> l)) ? 0 : versionState(l);
		boolean sel = row.isSelected();           // keep the normal selection colour
		row.pseudoClassStateChanged(PC_OLD_VERSION, s == 1 && !sel);
		row.pseudoClassStateChanged(PC_DELETED, s == 2 && !sel);
	}

	private static long versionNumber(String s) {
		try { return Long.parseLong(s.trim()); } catch (Exception e) { return -1; }
	}

	/**
	 * Context menu entry for an older version or a deleted row:
	 * <ul>
	 * <li>"\u21BB old version (UPDATE)[ of rowid N]" (database file / rollback journal) -> live row N of the database table</li>
	 * <li>"\u21BB updated in WAL frame n" (database file or WAL) -> version of the row in WAL frame n</li>
	 * <li>"\u2717 deleted ..." -> disabled entry: no current version</li>
	 * </ul>
	 */
	private MenuItem versionMenuItem(FQTableView table, ObservableList<TablePosition> selection) {
		if (selection == null || selection.isEmpty())
			return null;
		int r = selection.get(0).getRow();
		if (r < 0 || r >= table.getItems().size() || !(table.getItems().get(r) instanceof List<?> row) || row.size() < 5)
			return null;
		String pll = String.valueOf(row.get(2));
		long rowid = versionNumber(String.valueOf(row.get(3)));
		java.util.regex.Matcher m = java.util.regex.Pattern.compile("of rowid (\\d+)").matcher(pll);
		if (m.find())
			rowid = Long.parseLong(m.group(1));
		java.util.regex.Matcher wal = java.util.regex.Pattern.compile("updated in WAL frame (\\d+)").matcher(pll);

		if (wal.find()) {
			long frame = Long.parseLong(wal.group(1));
			MenuItem mi = new MenuItem("Go to newer version (WAL frame " + frame + (rowid > 0 ? ", rowid " + rowid : "") + ")");
			final long id = rowid;
			mi.setDisable(id <= 0);
			mi.setOnAction(e -> goToVersion(table, 1, id, frame));
			return mi;
		}
		if (pll.contains("old version (UPDATE)")) {
			MenuItem mi = new MenuItem("Go to current version" + (rowid > 0 ? " (rowid " + rowid + ")" : ""));
			final long id = rowid;
			mi.setDisable(id <= 0);
			mi.setOnAction(e -> goToVersion(table, 0, id, -1));
			return mi;
		}
		if (pll.contains("\u2717")) {
			MenuItem mi = new MenuItem("Row was deleted - no current version");
			mi.setDisable(true);
			return mi;
		}
		return null;
	}

	/**
	 * Selects the version of a row in the database table (source 0, live record) or in the WAL
	 * table (source 1, record of the given frame) of the same table name.
	 */
	private void goToVersion(FQTableView from, int source, long rowid, long frame) {
		Job job = from.job;
		TreeItem<NodeObject> parent = source == 1 ? job.walNode : job.getTreeItem();
		TreeItem<NodeObject> node = null;
		if (parent != null)
			for (TreeItem<NodeObject> c : parent.getChildren())
				if (c.getValue() != null && from.tablename.equals(c.getValue().name)) {
					node = c;
					break;
				}
		FQTableView target = null;
		if (node != null && node.getValue().tablePane != null) {
			for (javafx.scene.Node n : node.getValue().tablePane.getChildren())
				if (n instanceof FQTableView<?> t) {
					target = t;
					break;
				}
		}
		int index = -1;
		if (target != null) {
			ObservableList<?> items = target.getItems();
			for (int i = 0; i < items.size(); i++) {
				if (!(items.get(i) instanceof List<?> row) || row.size() < 5)
					continue;
				if (versionNumber(String.valueOf(row.get(3))) != rowid)
					continue;
				if (source == 0 && !Global.REGULAR_RECORD.equals(String.valueOf(row.get(4))))
					continue;                                    // the live record
				if (source == 1 && (row.size() < 9 || versionNumber(String.valueOf(row.get(8))) != frame))
					continue;                                    // the record of this WAL frame
				index = i;
				break;
			}
		}
		if (index < 0) {
			Alert alert = new Alert(AlertType.INFORMATION);
			alert.setTitle("Row versions");
			alert.setHeaderText(null);
			alert.setContentText("The " + (source == 1 ? "version in WAL frame " + frame : "current version")
					+ " of rowid " + rowid + " was not found in table " + from.tablename + ".");
			alert.showAndWait();
			return;
		}
		final FQTableView tbl = target;
		final int idx = index;
		if (tbl != from)
			tree.getSelectionModel().select(node);
		Platform.runLater(() -> {
			tbl.scrollTo(Math.max(0, idx - 2));
			tbl.getSelectionModel().clearSelection();
			tbl.getSelectionModel().select(idx);
			tbl.requestFocus();
		});
	}


	private void setContent(String data) {
		content.putString(data);
		clipboard.setContent(content);
	}

	/**
	 * Action handler method.
	 *
	 * @param table table object
	 */
	@SuppressWarnings({"rawtypes", "unchecked"})
	private void copyCellAction(FQTableView table) {

		final javafx.scene.input.Clipboard clipboard = javafx.scene.input.Clipboard.getSystemClipboard();
		final ClipboardContent content = new ClipboardContent();

		ObservableList<TablePosition> selection = table.getSelectionModel().getSelectedCells();
		if (selection.isEmpty())
			return;
		TablePosition tp = selection.get(0);
		int row = tp.getRow();
		int col = tp.getColumn();


		TableColumn tc = (TableColumn) table.getColumns().get(col);
		ObservableValue observableValue = tc.getCellObservableValue(row);

		String cellvalue = "";

		// not null-check: provide empty string for nulls
		if (observableValue != null) {
			cellvalue = (String) observableValue.getValue();

			// handle binary values like protocol buffers, Java serials or property lists
			if (cellvalue.startsWith("[BLOB-")) {

				tc = (TableColumn) table.getColumns().get(2);
				ObservableValue off = tc.getCellObservableValue(row);

				String path = SQLiteDatabaseCreator.getBLOBKey(cellvalue,table.dbname,(String)off.getValue());
				String data = table.job.bincache.getHexString(path);
				content.putString(data.toUpperCase());
				clipboard.setContent(content);
				return;
			}

		}

		content.putString(cellvalue);
		clipboard.setContent(content);


	}

	final javafx.scene.input.Clipboard clipboard = javafx.scene.input.Clipboard.getSystemClipboard();
	final ClipboardContent content = new ClipboardContent();


	/**
	 * This method handles the "copy lines" action. All data of all selected lines
	 * is copied to the system clipboard. BLOBs will be completely extracted from
	 * the file cache.
	 *
	 * @param table the table the action belongs to
	 */
	@SuppressWarnings({"rawtypes", "unchecked"})
	private void copyLineAction(FQTableView table) {

		StringBuffer sb = new StringBuffer();
		final javafx.scene.input.Clipboard clipboard = javafx.scene.input.Clipboard.getSystemClipboard();
		final ClipboardContent content = new ClipboardContent();
		ObservableList<TablePosition> selection = table.getSelectionModel().getSelectedCells();
		Iterator<TablePosition> iter = selection.iterator();

		String token = Global.CSV_SEPARATOR;

		if (token.equals("[TAB]"))
			token = "\t";


		while (iter.hasNext()) {

			TablePosition pos = iter.next();
			ObservableList<String> hl = (ObservableList<String>) table.getItems().get(pos.getRow());

			Iterator<String> s = hl.iterator();

			int current = 0;
			String offset = null;

			// BLOB handling
			while (s.hasNext()) {

				/* column for offset found? */
				if (current > 7) {
					offset = s.next();

					sb.append(token);
					sb.append(offset);
					current++;
					continue;
				}

				String cellvalue = s.next();

				/* BLOB-value found? */
				if (cellvalue.length() > 5) {

					int from = cellvalue.indexOf("BLOB-");
					int to = cellvalue.indexOf("]");

					if (from > 0 && to > 0) {

						String number = cellvalue.substring(from + 5, to);

						String path = GUI.baseDir + Global.separator + table.dbname + "_" + offset + "-" + number;
						String data = table.job.bincache.getHexString(path);
						cellvalue = data.toUpperCase();
					}
				}

				if (current > 0)
					sb.append(token);
				sb.append(cellvalue);
				current++;
			}
			sb.append("\n");
		}
		content.putString(sb.toString());
		clipboard.setContent(content);

	}


	/**
	 * Returns the tree-path for a given node item.
	 *
	 * @param item
	 * @return path as string
	 */
	private String getPath(TreeItem<NodeObject> item) {


		// create the entire path to the selected item.
		String path = item.getValue().name;
		TreeItem<NodeObject> tmp = item.getParent();

		while (tmp != null) {
			path = tmp.getValue().name + "/" + path;
			tmp = tmp.getParent();
		}

		return path;

	}

	/**
	 * Returns the currently selected tree node.
	 *
	 * @return node object selected
	 */
	public NodeObject getSelectedNode() {
		return tree.getSelectionModel().getSelectedItem().getValue();
	}

	/**
	 * Sometimes we need an empty table as a placeholder.
	 *
	 */
	@SuppressWarnings("rawtypes")
	protected void prepare_tree() {

		if (tree == null) {
			tree = new TreeView<>(root);
			tree.getSelectionModel().setSelectionMode(SelectionMode.SINGLE);
			tree.setCacheHint(CacheHint.SPEED);
		}

		rightSide.getChildren().add(rootPane);

		tree.getSelectionModel().selectedItemProperty().addListener((ChangeListener<TreeItem>) (observable, oldValue, newValue) -> {


			TreeItem<NodeObject> selectedItem = (TreeItem<NodeObject>) newValue;
			if (null == selectedItem) {
				Platform.runLater(() -> {
					rightSide.getChildren().clear();
					rightSide.getChildren().add(rootPane);
				});
				return;
			}

			NodeObject node = selectedItem.getValue();
			loadDeferredIndexOf(node);
			if (null != node.tablePane) {
				Platform.runLater(() -> {

					VBox hexPane = buildFileHexPane();

					formatBadge = new Label("\u2013");
					formatBadge.getStyleClass().add("format-badge");
					formatBadge.setPadding(new Insets(3, 10, 3, 10));

					Region spacer = new Region();
					VBox.setVgrow(spacer, Priority.ALWAYS);

					btnBinViewer = new Button("\uD83D\uDD0E Analyze");
					btnBinViewer.setOnAction(event -> {
						BinViewer.openBytes(currently_selected_hex, "BLOB-View");
					});

					VBox buttonpane = new VBox();
					buttonpane.setSpacing(15);
					buttonpane.setMargin(btnBinViewer, new Insets(10, 10, 10, 10));
					buttonpane.getChildren().addAll(formatBadge, spacer, btnBinViewer);
					btnBinViewer.setDisable(true);

					SplitPane dualPane = new SplitPane(hexPane, buttonpane);
					dualPane.setOrientation(Orientation.HORIZONTAL);
					dualPane.setDividerPositions(0.80);

					if (node.tablePane.getParent() != null) {
						javafx.scene.Parent p = node.tablePane.getParent();
						if (p instanceof javafx.scene.layout.Pane) {
							((javafx.scene.layout.Pane) p).getChildren().remove(node.tablePane);
						} else if (p.getParent() instanceof SplitPane) {
							((SplitPane) p.getParent()).getItems().remove(node.tablePane);
						}
					}

					SplitPane vSplit = new SplitPane();
					vSplit.setOrientation(Orientation.VERTICAL);
					vSplit.setDividerPositions(0.75);
					vSplit.getItems().add(node.tablePane);
					vSplit.getItems().add(dualPane);

					rightSide.getChildren().setAll(vSplit);
					VBox.setVgrow(vSplit, Priority.ALWAYS);
					VBox.setVgrow(node.tablePane, Priority.ALWAYS);

					disableButtons(false);
					// Lighthouse button only makes sense for response_records
					btnLocation.setDisable(!"response_records".equals(node.name));

				});
			}
			else // no table -> show db pane
			{

				if (node.isRoot) {
					rightSide.getChildren().clear();
					rightSide.getChildren().add(rootPane);

					disableButtons(true);
					Platform.runLater(() -> btnLocation.setDisable(true));

				} else {
					disableButtons(false);
					Platform.runLater(() -> btnLocation.setDisable(true));

					Platform.runLater(() -> {
						String tp = getPath(selectedItem);
						StackPane dbpanel = (StackPane) tables.get(tp);

						rightSide.getChildren().clear();
						if (null != dbpanel) {
							rightSide.getChildren().add(dbpanel);
							ThemeManager.setDark(ThemeManager.isDark());
							dbpanel.setPrefHeight(4000);
							VBox.setVgrow(dbpanel, Priority.ALWAYS);
						}


					});
				}
			}
		});


		tree.addEventFilter(javafx.scene.input.KeyEvent.KEY_PRESSED, event -> {
			if (event.getCode() != KeyCode.TAB) return;

			TreeItem<NodeObject> selectedItem = tree.getSelectionModel().getSelectedItem();
			if (selectedItem == null) return;

			NodeObject node = selectedItem.getValue();
			if (node == null || node.tablePane == null) return;

			// tablePane ist VBox: Index 0 = filterpane (HBox), Index 1 = FQTableView
			if (node.tablePane.getChildren().size() < 2) return;

			javafx.scene.Node tableNode = node.tablePane.getChildren().get(1);
			if (!(tableNode instanceof FQTableView)) return;

			FQTableView<?> tbl = (FQTableView<?>) tableNode;

			event.consume(); // Tab-Default-Navigation im Tree unterdrücken

			Platform.runLater(() -> {
				tbl.requestFocus();
				// Falls noch keine Zeile selektiert ist, erste Zeile wählen
				if (tbl.getSelectionModel().isEmpty() && !tbl.getItems().isEmpty()) {
					tbl.getSelectionModel().select(0);
					tbl.scrollTo(0);
				}
			});
		});


	}

	/**
	 * Depending on what is selected in the tree (db node or something else), we need to deactivate some of the
	 * menu items and buttons in the toolbar.
	 *
	 * @param active
	 */
	private void disableButtons(boolean active) {

		Platform.runLater(() -> {

			btnLLM.setDisable(active);
			btnSQL.setDisable(active);
			btnNodeQl.setDisable(active);
			btnFTS.setDisable(active);
			btnExport.setDisable(active);
			btnExportDB.setDisable(active);
			btnHTML.setDisable(active);
			btnCASE.setDisable(active);
			btnSchema.setDisable(active);
			hexViewBtn.setDisable(active);
			cmExport.setDisable(active);
			mntmExportDB.setDisable(active);
			mntmHex.setDisable(active);
			mntmSQL.setDisable(active);
			mntmSchema.setDisable(active);
			mntmHTML.setDisable(active);
		});
	}

	/**
	 * Derives a free (non-existing) target path for the SQLite database
	 * that is created when importing an ETSI Retained Data XML file. The
	 * database is placed next to the XML file and named after it, e.g.
	 * {@code daten.xml -> daten.sqlite}. If that name is already taken,
	 * a numeric suffix is appended.
	 *
	 * @param xmlFile the source XML file
	 * @return a non-existing target file for the converted SQLite database
	 */
	private File deriveSqliteTargetForXml(File xmlFile) {
		String base = xmlFile.getName();
		int dot = base.lastIndexOf('.');
		if (dot > 0) {
			base = base.substring(0, dot);
		}
		File parent = xmlFile.getParentFile();

		File target = new File(parent, base + ".sqlite");
		int counter = 1;
		while (target.exists()) {
			target = new File(parent, base + "_" + counter + ".sqlite");
			counter++;
		}
		return target;
	}

	/**
	 * Imports one or more ETSI Retained Data XML files into a single,
	 * shared SQLite database (see {@link fqlite.importer.EtsiXmlImportDialog}
	 * and {@link fqlite.importer.EtsiXmlImporter#importXmlFilesToSqlite}),
	 * then opens the resulting database exactly like any other SQLite file.
	 *
	 * <p>The target database is named after the first file in
	 * {@code xmlFiles} (see {@link #deriveSqliteTargetForXml}). Every
	 * imported row carries a {@code source_file} column identifying which
	 * of the {@code xmlFiles} it came from, so records from different
	 * source files remain distinguishable even after being merged into the
	 * same database.</p>
	 *
	 * @param xmlFiles the ETSI XML file(s) to import; must not be empty
	 */
	private void importXmlFilesCombined(List<File> xmlFiles) {
		if (xmlFiles == null || xmlFiles.isEmpty()) {
			return;
		}
		File targetDb = deriveSqliteTargetForXml(xmlFiles.get(0));
		File converted = EtsiXmlImportDialog.show(this.stage, xmlFiles, targetDb);
		if (converted == null) {
			return;
		}
		open_db(converted);   // offers the direct Lighthouse mode for large results
	}

	/**
	 * Show an open dialog and import <code>sqlite</code>-file.
	 * After selecting a file, the import will be automatically
	 * started.
	 *
	 * <p>If the selected (or dropped) file is an ETSI Retained Data XML
	 * export (TS 102 657), it is automatically converted into a SQLite
	 * database first (see {@link fqlite.importer.EtsiXmlImportDialog}), and
	 * the resulting database is opened/imported as usual.
	 *
	 */
	public synchronized void open_db(File f){

		/* Prevent concurrent imports: check if any known job is still processing */
		List<TreeItem<NodeObject>> openDbs = TreeHelper.getFirstLevelTreeItems(tree);
		for (TreeItem<NodeObject> item : openDbs) {
			NodeObject no = item.getValue();
			if (no != null && no.job != null && no.job.runningTasks.get() > 0) {
				Alert alert = new Alert(AlertType.INFORMATION);
				alert.setTitle("Import running");
				alert.setContentText("An import is already in progress. Please wait until it finishes before opening another database.");
				alert.showAndWait();
				return;
			}
		}
		File file = f;

		if (file == null) {
			FileChooser fileChooser = new FileChooser();
			fileChooser.getExtensionFilters().addAll(
					new FileChooser.ExtensionFilter("<all>", "*.*")
					, new FileChooser.ExtensionFilter(".sqlite", "*.sqlite")
					, new FileChooser.ExtensionFilter(".db", "*.db")
					, new FileChooser.ExtensionFilter(".xml (ETSI Retained Data)", "*.xml")
			);
			List<File> selected = fileChooser.showOpenMultipleDialog(this.stage);
			if (selected == null || selected.isEmpty()) {
				return;
			}
			fileChooser.setInitialDirectory(selected.get(0).getParentFile());

			/*
			 * Several files can be selected at once. All .xml files among
			 * them are imported together into one shared SQLite database
			 * (see importXmlFilesCombined); any other selected files
			 * (.sqlite/.db/...) are opened individually, same as before.
			 */
			List<File> xmlSelection = new ArrayList<>();
			List<File> otherSelection = new ArrayList<>();
			for (File selectedFile : selected) {
				if (selectedFile.getName().toLowerCase(Locale.ROOT).endsWith(".xml")) {
					xmlSelection.add(selectedFile);
				} else {
					otherSelection.add(selectedFile);
				}
			}
			if (!xmlSelection.isEmpty()) {
				importXmlFilesCombined(xmlSelection);
			}
			for (File other : otherSelection) {
				open_db(other);
			}
			return;
		}

		/*
		 * ETSI Retained Data XML export (TS 102 657): convert it into a
		 * SQLite database first, then continue opening the converted
		 * database as usual. The conversion runs automatically -- no
		 * further user interaction is required besides the progress dialog.
		 * (A single passed-in .xml file -- e.g. from drag & drop -- is just
		 * a one-element batch; see importXmlFilesCombined.)
		 */
		if (file.getName().toLowerCase(Locale.ROOT).endsWith(".xml")) {
			importXmlFilesCombined(List.of(file));
			return;
		}

		/* Large Lighthouse (ETSI) database: offer the read-only direct mode */
		if (offerLighthouseDirect(file)) {
			return;
		}

		/* Check if this database is already loaded */
		final String canonicalPath;
		try {
			canonicalPath = file.getCanonicalPath();
		} catch (IOException e) {
			AppLog.error("Could not resolve canonical path for " + file.getAbsolutePath() + ": " + e.getMessage());
			return;
		}
		for (TreeItem<NodeObject> item : openDbs) {
			NodeObject no = item.getValue();
			if (no != null && no.job != null) {
				try {
					String loadedPath = new File(no.job.path).getCanonicalPath();
					if (loadedPath.equals(canonicalPath)) {
						Alert alert = new Alert(AlertType.WARNING);
						alert.setTitle("Database already loaded");
						alert.setHeaderText(file.getName() + " is already open.");
						alert.setContentText("This database has already been imported. Close it first before importing it again.");
						alert.showAndWait();
						return;
					}
				} catch (IOException ignore) {
					// if we can't resolve the path, don't block the import
				}
			}
		}



		/* check file size - the size has to be at least 512 Byte */
		if (file.length() < 512) {
			Alert alert = new Alert(AlertType.ERROR);
			alert.setTitle("Error");
			alert.setContentText("File size is smaller than 512 bytes. Import stopped.");
			alert.showAndWait();
			return;
		} else if (file.length() > 8000000000L) {
			Alert alert = new Alert(AlertType.ERROR);
			alert.setTitle("Error");
			alert.setContentText("File is too large. Import stopped.");
			alert.showAndWait();
			return;
		}

		File dbFile = file;
		RecentFiles.add(RecentFiles.Mode.DATABASE, file);

		boolean encrypted = looksEncrypted(dbFile);
		AppLog.info("File: " + dbFile.getName() + " | encrypted: " + encrypted);

		if (encrypted) {

			// Show decryption dialog
			Optional<SQLCipherParams> paramsOpt = SQLCipherDecryptDialog.show(this.stage);

			if (paramsOpt.isEmpty()) {
				AppLog.info("User cancelled the decryption dialog.");
			}

			SQLCipherParams params = paramsOpt.get();

			// Forensic page-level decrypt (preserves everything)
			File plainDb = DecryptProgressDialog.show(this.stage, dbFile, params);
			System.out.println(plainDb);
			file = plainDb;

			try {
				SQLCipherForensicExport.Result result =

						SQLCipherForensicExport.exportAll(
								dbFile,
								new File(dbFile.getParent()),
								params,
								(current, total) -> {});
			} catch (Exception e) {
				throw new RuntimeException(e);
			}


			// WAL und Journal werden automatisch erkannt und verarbeitet
			//if (result.walDb() != null) {
			// WAL war vorhanden – merged DB öffnen
			//	loadDatabase(result.walDb());
			//} else {
			//	loadDatabase(result.mainDb());
			//}

		}


		RandomAccessFile raf = null;
		boolean abort = false;
		/* check header string for magic number to match */
		try {
			raf = new RandomAccessFile(file, "r");
			byte[] h = new byte[16];
			raf.read(h);
			if (!Auxiliary.bytesToHex3(h).equals(Job.MAGIC_HEADER_STRING)) {
				abort = true;
				Alert alert = new Alert(AlertType.ERROR);
				alert.setTitle("Error");
				alert.setContentText("Couldn't find a valid SQLite3 magic. Import stopped.");
				alert.showAndWait();

			}


			/*
			 * Compute the entropy for the first bytes of the database.
			 * This is where the schema definition normally resides. If
			 * The entropy is higher than 7.5; it is definitely encrypted.
			 */


			byte[] begin;
			if (raf.length() >= 4096)
				begin = new byte[4000];
			else
				begin = new byte[400];

			raf.read(begin);
			double entropy = Auxiliary.entropy(begin);
			System.out.println("Entropy::" + entropy);
			if (entropy > 7.5) {
				abort = true;
				Alert alert = new Alert(AlertType.ERROR);
				alert.setTitle("Error");
				alert.setContentText("The database file seems to be encrypted! \n Entropy value : " + entropy + " \n Import stopped.");
				alert.showAndWait();

			}


		} catch (Exception err) {
			Alert alert = new Alert(AlertType.ERROR);
			alert.setTitle("Error");
			alert.setContentText("IO-Exception. Cloud not open file.");
			alert.showAndWait();
			abort = true;
		} finally {
			try {
				raf.close();
			} catch (IOException err) {
				AppLog.error(err.getMessage());
			}
		}
		/* no valid file or no permissions -> cancel import */
		if (abort)
			return;

		FileInfo info = new FileInfo(file.getAbsolutePath());
		ThemeManager.subscribe(info);

		DBPropertyPanel panel = new DBPropertyPanel(this, info, file.getName());
		panel.setPrefHeight(4000);
		VBox.setVgrow(panel, Priority.ALWAYS);


		NodeObject o = new NodeObject(file.getName(), null, -1, FileType.SQLiteDB, 99, false);
		TreeItem<NodeObject> dbNode = new TreeItem<>(o);
		dbNode.setGraphic(createFadeTransition("loading..."));
		root.getChildren().add(dbNode);

		/* insert Panel with general header information for this database */
		String tp = getPath(dbNode);

		Job job = new Job();
		tables.put(tp, panel);
		dbnames.add(file.getName());


		/* Does a companion RollbackJournal exist? */
		if (doesRollbackJournalExist(file.getAbsolutePath()) > 0) {
			NodeObject ro = new NodeObject(file.getName() + "-journal", null, -1,
					FileType.RollbackJournalLog, 100, false);
			rjNode = new TreeItem<>(ro);
			dbnames.add(file.getName() + "-journal");

			rjNode.setGraphic(createFadeTransition("loading..."));

			root.getChildren().add(rjNode);

			/* insert Panel with general header information for this database */
			String tpr = getPath(rjNode);
			FileInfo rinfo = new FileInfo(file.getAbsolutePath() + "-journal");
			ThemeManager.subscribe(rinfo);
			RollbackPropertyPanel rpanel = new RollbackPropertyPanel(rinfo);
			tables.put(tpr, rpanel);

			job.rjNode = rjNode;
			job.setRollbackPropertyPanel(rpanel);
			ro.job = job;
			ro.job.readRollbackJournal = true;
			ro.job.readWAL = false;

		}

		/* Does a companion WAL-archive exist? */
		else if (doesWALFileExist(file.getAbsolutePath()) > 0) {

			NodeObject wo = new NodeObject(file.getName() + "-wal", null, -1, FileType.WriteAheadLog, 101, false);
			walNode = new TreeItem<>(wo);
			walNode.setGraphic(createFadeTransition("loading..."));
			dbnames.add(file.getName() + "-wal");

			root.getChildren().add(walNode);

			/* insert Panel with general header information for this database */
			String tpw = getPath(walNode);
			FileInfo winfo = new FileInfo(file.getAbsolutePath() + "-wal");
			ThemeManager.subscribe(winfo);
			WALPropertyPanel wpanel = new WALPropertyPanel(winfo, this);
			winfo.setTheme(ThemeManager.isDark());
			tables.put(tpw, wpanel);
			job.walNode = walNode;

			job.setWALPropertyPanel(wpanel);
			wo.job = job;
			wo.job.readWAL = true;
			wo.job.readRollbackJournal = false;

		}

		tree.refresh();

		job.setPropertyPanel(panel);
		job.setGUI(this);
		job.setTreeItem(dbNode);
		job.setPath(file.getAbsolutePath());
		fqlite.forensics.Evidence.register(file.getAbsolutePath());
		Importer.createAndShowGUI(this, file.getAbsolutePath(), job, dbNode);
		o.job = job;

		int idx = tree.getRow(dbNode);

		tree.getSelectionModel().select(idx);
		tree.scrollTo(idx);

	}

	/**
	 * During import, a fading "loading..." message is shown. This method
	 * creates a label for this purpose.
	 *
	 * @param msg labeltext
	 * @return
	 */
	private Label createFadeTransition(String msg) {
		Label l = new Label(msg);
		FadeTransition fadeTransition = new FadeTransition(Duration.seconds(1.0), l);
		fadeTransition.setFromValue(1.0);
		fadeTransition.setToValue(0.0);
		fadeTransition.setCycleCount(Animation.INDEFINITE);
		fadeTransition.play();
		return l;
	}

	/**
	 * Try to find out if there is a companion WAL-Archive. This file can be found
	 * in the same directory as the database file, and also has the same name as the
	 * database, but with 4 characters added to the end – “-wal”
	 *
	 * @param dbfile database filename
	 * @return true, if file exists.
	 */
	public static long doesWALFileExist(String dbfile) {


		String walpath = dbfile + "-wal";
		Path path = Paths.get(walpath);

		if (Files.exists(path, LinkOption.NOFOLLOW_LINKS))
			try {
				return Files.size(path);
			} catch (IOException e) {
				e.printStackTrace();
			}

		return -1L;

	}

	/**
	 * Try to find out if there is a companion RollbackJournal-File. This file can
	 * be found in the same directory as the database file, and also has the same
	 * name as the database, but with 8 characters added to the end – “-journal”
	 *
	 * @param dbfile database filename
	 * @return file size of the rollback-journal archive or -1 if no journal files exist.
	 */
	public static long doesRollbackJournalExist(String dbfile) {
		String rolpath = dbfile + "-journal";
		Path path = Paths.get(rolpath);

		if (Files.exists(path, LinkOption.NOFOLLOW_LINKS))
			try {
				return Files.size(path);
			} catch (IOException e) {
				e.printStackTrace();
			}

		return -1L;

	}

	/**
	 * Print a new message to the trace window at the bottom of the screen.
	 *
	 * @param message the log message
	 */
	protected void doLog(String message) {
		AppLog.info(message);
	}


	/**
	 * This method is called to transfer the recovered data of a database to a new database.
	 *
	 * @param no Database node for export
	 */
	private void export_db(NodeObject no) {

		boolean success;

		FileChooser fileChooser = new FileChooser();
		fileChooser.setTitle("Export recovered data to a new Database");
		fileChooser.setInitialFileName(prepareDefaultDBName(no.name));
		File f = fileChooser.showSaveDialog(stage);

		if (null == f)
			return;

		ExportType etype = switch (no.tabletype) {
			case 99 -> ExportType.SQLITEDB;
			case 100 -> ExportType.ROLLBACKJOURNAL;
			case 101 -> ExportType.WALARCHIVE;
			default -> null;
		};

		Map<File, Long> before = fqlite.forensics.Evidence.snapshot(f.getParentFile());
		success = no.job.exportDB(no.job.filename, f.getAbsolutePath(), etype);
		if (success)
			writeExportManifest("SQLite database", no, f, before);

	}


	/**
	 * This method is called to transfer the recovered data of a database to a new database.
	 *
	 * @param no Database node for export
	 */
	private void export_html(NodeObject no) {

		boolean success;

		FileChooser fileChooser = new FileChooser();
		fileChooser.setTitle("Export recovered data to html report");
		fileChooser.setInitialFileName(prepareDefaultHtmlReportName(no.name));
		File f = fileChooser.showSaveDialog(stage);

		if (null == f)
			return;

		int tp;
		if(no.isTable){

			TreeItem<NodeObject> parent = getDatabaseNode();
			tp = parent.getValue().tabletype;
		}
		else
			tp = no.tabletype;


		ExportType etype = switch (tp) {
			case 99  -> ExportType.SQLITEDB;
			case 100 -> ExportType.ROLLBACKJOURNAL;
			case 101 -> ExportType.WALARCHIVE;
			default -> null;
		};

		try {
			Map<File, Long> before = fqlite.forensics.Evidence.snapshot(f.getParentFile());
			no.job.exportToHtml(no.job.filename, f.getAbsolutePath(), f.getParent(), etype, no.isTable, no.name);
			writeExportManifest("HTML report", no, f, before);
			openInBrowser(f.getAbsolutePath(), gui.getHostServices());
		} catch (IOException e) {
			throw new RuntimeException(e);
		}

	}

	/**
	 * This method is called to transfer the recovered data of a database to a new database.
	 *
	 * @param no Database node for export
	 */
	private void export_case(NodeObject no) {

		boolean success;

		FileChooser fileChooser = new FileChooser();
		fileChooser.setTitle("Export recovered data to CASE ONTOLOGY file ");
		fileChooser.setInitialFileName(prepareDefaultCASEReportName(no.name));
		File f = fileChooser.showSaveDialog(stage);

		if (null == f)
			return;

		int tp;
		if(no.isTable){

			TreeItem<NodeObject> parent = getDatabaseNode();
			tp = parent.getValue().tabletype;
		}
		else
			tp = no.tabletype;


		ExportType etype = switch (tp) {
			case 99  -> ExportType.SQLITEDB;
			case 100 -> ExportType.ROLLBACKJOURNAL;
			case 101 -> ExportType.WALARCHIVE;
			default -> null;
		};

		try {
			Map<File, Long> before = fqlite.forensics.Evidence.snapshot(f.getParentFile());
			no.job.exportToCASE(no.job.filename, f.getAbsolutePath(), f.getParent(), etype, no.isTable, no.name);
			writeExportManifest("CASE/UCO JSON-LD", no, f, before);
			//openInBrowser(f.getAbsolutePath(), gui.getHostServices());
		} catch (IOException e) {
			throw new RuntimeException(e);
		}

	}





	public void openInBrowser(String htmlFilePath, HostServices hostServices) {
		try {
			File htmlFile = new File(htmlFilePath);
			String url = htmlFile.toURI().toString();
			hostServices.showDocument(url);
		} catch (Exception e) {
			e.printStackTrace();
			System.err.println("An error occurred while try to open browser: " + e.getMessage());
		}
	}


	/**
	 * This method is called to write the contents of a database to a CSV file.
	 *
	 * @param no Database node for export
	 */
	private void export2csv(NodeObject no) {

		if (null == no)
			return;

		FileChooser fileChooser = new FileChooser();
		fileChooser.setTitle("Export to .csv");
		fileChooser.setInitialFileName(prepareDefaultFileName(no.name));
		File f = fileChooser.showSaveDialog(stage);

		if (null == f)
			return;

		boolean success = false;
		Map<File, Long> before = fqlite.forensics.Evidence.snapshot(f.getParentFile());

		switch (no.tabletype) {
			case 0:    // table
			case 1:   // index

				success = no.job.exportResults2File(f, no.name, no.type, ExportType.SINGLETABLE);
				break;

			case 99:   // database

				success = no.job.exportResults2File(f, no.name, no.type, ExportType.SQLITEDB);
				break;

			case 100:   // journal

				success = no.job.exportResults2File(f, no.name, no.type, ExportType.ROLLBACKJOURNAL);
				break;


			case 101:   // wal

				success = no.job.exportResults2File(f, no.name, no.type, ExportType.WALARCHIVE);
				break;

			default:  // root;
		}

		if (success) {
			writeExportManifest("CSV", no, f, before);
			Alert alert = new Alert(AlertType.INFORMATION);
			alert.setTitle("Success Info");
			alert.setContentText("Data of " + no.name + " exported successfully to \n" + f.getAbsolutePath()
					+ "\n(manifest with SHA-256: " + f.getName() + ".manifest.json)");
			alert.showAndWait();
		}


	}

	/**
	 * Returns a filename with a time stamp in ISO_DATE_TIME format.
	 *
	 * @param nameofnode
	 * @return filename with timestamp included.
	 */
	private String prepareDefaultFileName(String nameofnode) {
		LocalDateTime now = LocalDateTime.now();
		DateTimeFormatter df;
		df = DateTimeFormatter.ISO_DATE_TIME; // 2020-01-31T20:07:07.095
		String date = df.format(now);
		date = date.replace(":", "_");
		return nameofnode + date + ".csv";
	}

	/**
	 * Returns a filename with a time stamp in ISO_DATE_TIME format.
	 *
	 * @param nameofnode
	 * @return dbname with timestamp included.
	 */
	private String prepareDefaultDBName(String nameofnode) {
		LocalDateTime now = LocalDateTime.now();
		DateTimeFormatter df;
		df = DateTimeFormatter.ISO_DATE_TIME; // 2020-01-31T20:07:07.095
		String date = df.format(now);
		date = date.replace(":", "_");
		return nameofnode + date + ".sqlite";
	}

	private String prepareDefaultHtmlReportName(String nameofnode) {
		LocalDateTime now = LocalDateTime.now();
		DateTimeFormatter df;
		df = DateTimeFormatter.ISO_DATE_TIME; // 2020-01-31T20:07:07.095
		String date = df.format(now);
		date = date.replace(":", "_");
		return nameofnode + date + ".html";
	}

	private String prepareDefaultCASEReportName(String nameofnode) {
		LocalDateTime now = LocalDateTime.now();
		DateTimeFormatter df;
		df = DateTimeFormatter.ISO_DATE_TIME; // 2020-01-31T20:07:07.095
		String date = df.format(now);
		date = date.replace(":", "_");
		return nameofnode + date + ".jsonld";
	}



	/**
	 * This method is used to insert new records into an output table.
	 *
	 * @param treepath   the table name
	 * @param rows       String array with data rows
	 * @param isWALTable this table to fill is a WAL-Table
	 */
	/** table items (the list behind FilteredList/SortedList) of every table view, by tree path */
	private final ConcurrentHashMap<String, ObservableList<ObservableList>> tableItems = new ConcurrentHashMap<>();

	/**
	 * Prepares a row that is added to a table after {@link #update_table}: BLOB format icons
	 * and the line number in front, exactly as update_table() does for the initial rows.
	 */
	public static void prepareRow(ObservableList<String> row, List<byte[]> raw, int lineno) {
		int c = 0;
		for (String cell : row) {
			if (cell != null && cell.startsWith("[BLOB") && raw != null && c < raw.size()) {
				byte[] value = raw.get(c);
				switch (FormatDetector.detect(value)) {
					case PNG, GIF, BMP, JPEG, TIFF, HEIC -> row.set(c, cell + "\uD83D\uDDBC\uFE0F");
					case PDF -> row.set(c, cell + "\uD83D\uDCD6");
					default -> { }
				}
			}
			c++;
		}
		row.add(0, lineNumber(lineno));
	}

	/** status line of a table whose live index entries are not loaded yet */
	private void setDeferredHint(String treepath, int loaded, int deferred) {
		Platform.runLater(() -> {
			try {
				VBox tablepanel = (VBox) tables.get(treepath);
				Label statusline = (Label) tablepanel.getChildren().get(2);
				String text = statusline.getText();
				int idx = text.indexOf(" | ");
				String base = idx > 0 ? text.substring(0, idx) : text;
				statusline.setText(base + " | rows: " + loaded + " deleted/freelist, " + String.format("%,d", deferred)
						+ " live entries are loaded when the table is opened");
			} catch (Exception e) {
				AppLog.debug("status line: " + e.getMessage());
			}
		});
	}

	/**
	 * Called by {@link Job#loadDeferredIndex} when the live entries of an index were loaded:
	 * adds them to the open table view.
	 */
	public void deferredRowsLoaded(Job job, String table, List<ObservableList<String>> added) {
		String treepath = job.guitab.get(table);
		if (treepath == null)
			return;
		Runnable r = () -> {
			ObservableList<ObservableList> items = tableItems.get(treepath);
			if (items != null)
				items.addAll(added);
			try {
				VBox tablepanel = (VBox) tables.get(treepath);
				Label statusline = (Label) tablepanel.getChildren().get(2);
				String text = statusline.getText();
				int idx = text.indexOf(" | ");
				String base = idx > 0 ? text.substring(0, idx) : text;
				ObservableList<ObservableList<String>> rows = job.resultlist.get(table);
				statusline.setText(base + " | rows: " + (rows == null ? added.size() : rows.size()));
			} catch (Exception e) {
				AppLog.debug("status line: " + e.getMessage());
			}
		};
		if (Platform.isFxApplicationThread())
			r.run();
		else
			Platform.runLater(r);
	}

	/**
	 * Loads the live entries of the index behind {@code node} in the background if they are
	 * not loaded yet (called when the table is selected in the tree).
	 */
	private void loadDeferredIndexOf(NodeObject node) {
		if (node == null || node.job == null || !node.job.isIndexDeferred(node.name))
			return;
		final Job job = node.job;
		final String name = node.name;
		doLog("Loading " + String.format("%,d", job.deferredLiveRows(name)) + " live entries of index " + name + " ...");
		Thread t = new Thread(() -> {
			try {
				job.loadDeferredIndex(name);
				Platform.runLater(() -> doLog("Live entries of index " + name + " loaded."));
			} catch (Exception e) {
				AppLog.error("Loading index " + name + " failed: " + e.getMessage());
			}
		}, "load-index-" + name);
		t.setDaemon(true);
		t.start();
	}

	/** shared line-number strings: every table numbers its rows 1..n, so the strings repeat */
	private static String[] lineNumbers = new String[0];

	/**
	 * Line number as a shared {@code String} ("1", "2", ...). The tables of a
	 * database all number their rows from 1, so instead of one new string per
	 * row (millions for large databases) every number exists once.
	 */
	static synchronized String lineNumber(int n) {
		if (n <= 0)
			return String.valueOf(n);
		if (n > lineNumbers.length) {
			String[] bigger = new String[Math.max(n, lineNumbers.length * 2)];
			System.arraycopy(lineNumbers, 0, bigger, 0, lineNumbers.length);
			lineNumbers = bigger;
		}
		String s = lineNumbers[n - 1];
		if (s == null)
			lineNumbers[n - 1] = s = String.valueOf(n);
		return s;
	}

	@SuppressWarnings({"unchecked", "rawtypes"})
	public void update_table(String treepath, ObservableList<ObservableList<String>> rows, ObservableList<ObservableList<byte[]>> rawbytes, boolean isWALTable) {

		if (null == treepath)
			return;

		datasets.put(treepath, rows);

		int linenumber = 0;
		int r = 0;
		for (ObservableList<String> row : rows) {
			// index loop: the cell is replaced (row.set) while walking the row
			for (int c = 0; c < row.size(); c++) {
				String cell = row.get(c);
				if (cell != null && cell.startsWith("[BLOB") && rawbytes != null && r < rawbytes.size()) {
					if (c < rawbytes.get(r).size()) {
						byte[] value = rawbytes.get(r).get(c);
						// picture, PDF, video, audio, encrypted value, Core Data reference
						String icon = BinaryFormatDetector.icon(BinaryFormatDetector.detect(value));
						if (icon != null)
							row.set(c, cell + (cell.endsWith(" ") ? "" : " ") + icon);
					}
				}
			}
			// NOTE: `rawbytes` (the hexdumplist row used later by
			// getBytesForCell()/click-handlers to look up raw bytes for the
			// selected cell) is looked up by TableColumn *position*
			// (colIndex = pos.getColumn()), not by `row`'s data index. The 5
			// fixed meta TableColumns (line number, status, offset, pll,
			// rowid) occupy positions 0-4, and dynamic data columns start at
			// position 5 — which already lines up with the 5 meta entries
			// (table name/pll/rowid/status/offset) that Auxiliary/Carver
			// place at the front of every hexdumplist row, so dynamic column
			// i sits at rawbytes index (5 + i), exactly matching its
			// TableColumn position. `row` (the String data) gets an extra
			// line-number column prepended below because its cellValueFactory
			// callbacks address fixed indices (get(0), get(2)..get(5), get(i+6))
			// rather than TableColumn position - but `rawbytes` must NOT get
			// that same prepend, since nothing reads it by that shifted
			// indexing scheme. Inserting a matching null here (as a previous
			// fix attempted) shifts every dynamic column's raw bytes one slot
			// to the right relative to colIndex, so selecting a cell ends up
			// reading the *previous* column's hex value - exactly the
			// "hexdump shows the column to the left" bug.
			r++;
			row.add(0, lineNumber(++linenumber));
		}

		// define an array list for all table rows
		ObservableList<ObservableList> obdata = FXCollections.observableArrayList();
		for (ObservableList<String> row : rows) {
			obdata.add(row);
		}
		tableItems.put(treepath, obdata);
		// first get the right table
		FQTableView tb;
		TextField filterField;
		ComboBox columnselector;
		Button clearFilter;

		try {

			VBox tablepanel = (VBox) tables.get(treepath);
			VBox.setVgrow(tablepanel, Priority.ALWAYS);
			HBox filterpane = (HBox) tablepanel.getChildren().get(0);
			columnselector = (ComboBox) filterpane.getChildren().get(0);
			filterField = (TextField) filterpane.getChildren().get(1);
			clearFilter = (Button) filterpane.getChildren().get(2);
			tb = (FQTableView) tablepanel.getChildren().get(1);
			Label statusline = (Label) tablepanel.getChildren().get(2);
			String text = statusline.getText();
			statusline.setText(text + " | rows: " + rows.size());
		} catch (Exception err) {
			AppLog.error(err.getMessage());
			return;
		}

		/* Just in case ;-) */
		if (tb == null) {
			AppLog.info(">>>> Unkown tablename" + treepath);
			return;
		}

		// determine the right tree item for a given treepath from the hashtable
		TreeItem<NodeObject> node = treeitems.get(treepath);

		// index whose live entries are loaded on demand: it has data, and says so
		int deferred = 0;
		if (null != node && node.getValue() != null && node.getValue().job != null)
			deferred = node.getValue().job.deferredLiveRows(node.getValue().name);
		if (deferred > 0)
			setDeferredHint(treepath, rows.size(), deferred);

		if (null != node && (rows.size() > 0 || deferred > 0)) {
			node.getValue().hasData = true;

			Platform.runLater(() -> {
				String icon = null;
				if (node.getValue().tabletype == 0) // normal table with rows
					icon = "table-icon";
				if (node.getValue().tabletype == 1) // index table with rows
					icon = "table-key-icon";
				if (null == icon)
					return;
				ImageView iv = loadIcon(icon, 16);

				node.setGraphic(null);
				node.setGraphic(iv);
				TreeItem.graphicChangedEvent();
				TreeItem.valueChangedEvent();
				tree.refresh();
			});

		}

		final TextField ff = filterField;
		final ComboBox cs = columnselector;
		clearFilter.setOnAction(e -> {
			ff.clear();
			cs.getSelectionModel().select(0);
		});

		Iterator it = tb.getColumns().iterator();
		ArrayList<String> cnames = new ArrayList<String>();
		while (it.hasNext()) {
			TableColumn tc = (TableColumn) it.next();
			cnames.add(tc.getText().toLowerCase());
		}

		final List<String> fnames = cnames;


		FilteredList<ObservableList> filteredData = new FilteredList<>(obdata, p -> true);

		final TextField ffield = filterField;
		columnselector.getSelectionModel().selectedItemProperty().addListener((options, oldValue, newValue) -> {
			filter(treepath, fnames, columnselector, filteredData, null, ffield.textProperty().getValue());
			updatestatusline(treepath, filteredData.size(), rows.size());
		});

		filterField.textProperty().addListener((observable, oldValue, newValue) -> {
			filter(treepath, fnames, columnselector, filteredData, oldValue, newValue);
			updatestatusline(treepath, filteredData.size(), rows.size());
		});

		SortedList<ObservableList> sortedData = new SortedList<>(filteredData);

		// Muss auf FX-Thread laufen - egal ob schon drauf oder nicht
		Runnable applyItems = () -> {
			sortedData.comparatorProperty().bind(tb.comparatorProperty());
			tb.setItems(sortedData);

			final TableView tb2 = tb;
			tb.getSelectionModel().getSelectedItems().addListener((ListChangeListener.Change c) -> {
				if (tb2 != null) {
					int selecteditems = tb2.getSelectionModel().getSelectedCells().size();
					VBox tablepanel = (VBox) tables.get(treepath);
					Label statusline = (Label) tablepanel.getChildren().get(2);
					String text = statusline.getText();
					int idx = text.indexOf(" | rows: ");
					if (idx > 0)
						statusline.setText(text.substring(0, idx) + " | rows: " + rows.size() + " | selected rows: " + selecteditems);
				}
			});

			ObservableList columlist = tb.getColumns();
			for (int i = 0; i < columlist.size(); i++)
				resizeColumnManually((TableColumn) columlist.get(i));
		};

		if (Platform.isFxApplicationThread()) {
			applyItems.run();
		} else {
			Platform.runLater(applyItems);
		}

		final TableView tb2 = tb;

		// 6. Update Status line
		tb.getSelectionModel().getSelectedItems().addListener((ListChangeListener.Change c) -> {

					if (tb2 != null) {
						int selecteditems = tb2.getSelectionModel().getSelectedCells().size();
						VBox tablepanel = (VBox) tables.get(treepath);
						Label statusline = (Label) tablepanel.getChildren().get(2);
						String text = statusline.getText();
						int idx = text.indexOf(" | rows: ");
						if (idx > 0)
							statusline.setText(text.substring(0, idx) + " | rows: " + rows.size() + " | selected rows: " + selecteditems);
					}

				}

		);

		// new: resize columns
		ObservableList columlist = tb.getColumns();
		for (int i = 0; i < columlist.size(); i++)
			resizeColumnManually((TableColumn) columlist.get(i));

	}

	private void filter(String treepath, List<String> fnames, ComboBox<String> columnselector,
						@SuppressWarnings("rawtypes") FilteredList<ObservableList> filteredData,
						String oldValue, String newValue) {

		filteredData.setPredicate(r -> {

			// Bug 2 fix: null-safe guard
			if (newValue == null || newValue.isEmpty()) {
				return true; // leeres Suchfeld → alle Zeilen anzeigen
			}

			String lowerCaseFilter = newValue.toLowerCase();
			String clvalue = columnselector.getSelectionModel().getSelectedItem();
			String cname;

			if (clvalue != null && !clvalue.startsWith("All Columns")) {
				// Fall: bestimmte Spalte ausgewählt
				if (clvalue.equals("Status"))
					clvalue = "";

				cname = clvalue.toLowerCase();
				String searchfor = lowerCaseFilter.trim();  // korrekt aus lowerCaseFilter befüllt
				int cnumber = fnames.indexOf(cname);
				cnumber++;

				if (r.size() > cnumber) {
					cnumber = switch (cname) {
						case Global.col_pll    -> 2;
						case Global.col_rowid  -> 3;
						case Global.col_status -> 4;
						case Global.col_offset -> 5;
						default                -> cnumber;
					};
					String value = (String) r.get(cnumber);
					return value != null && value.toLowerCase().contains(searchfor);
				}
			} else {
				// Bug 1 fix: searchfor auf lowerCaseFilter setzen, nicht auf ""
				String searchfor = lowerCaseFilter;
				for (Object o : r) {
					String value = (String) o;
					if (value != null && value.toLowerCase().contains(searchfor)) {
						return true;
					}
				}
			}

			return false;
		});
	}


	private void updatestatusline(String treepath, int number, int total) {

		VBox tablepanel1 = (VBox) tables.get(treepath);
		Label statusline1 = (Label) tablepanel1.getChildren().get(2);
		String text1 = statusline1.getText();
		int idx1 = text1.indexOf(" | ");
		if (idx1 > 0)
			statusline1.setText(text1.substring(0, idx1) + " | showing " + number + " of " + total + " rows ");
		else
			statusline1.setText(" | showing " + number + " of " + total + " rows ");
	}


	public ConcurrentHashMap<Object, String> getRowcolors() {
		return rowcolors;
	}


	private static class CustomComparator implements Comparator<String> {

		@Override
		public int compare(String o1, String o2) {

			if (o1 == null && o2 == null)
				return 0;
			if (o1 == null)
				return -1;
			if (o2 == null)
				return 1;

			if (o1.isEmpty())
				return -1;

			char ch = o1.charAt(0);

			// only if o1 starts with a number or a sign
			if ((ch >= '0' && ch <= '9') || ch == '-' || ch == '+') {
				Integer i1 = null;
				try {
					i1 = Integer.valueOf(o1);
				} catch (NumberFormatException ignored) {
				}
				Integer i2 = null;
				try {
					i2 = Integer.valueOf(o2);
				} catch (NumberFormatException ignored) {
				}

				if (i1 == null && i2 == null)
					return o1.compareTo(o2);
				if (i1 == null)
					return -1;
				if (i2 == null)
					return 1;

				return i1 - i2;
			}

			// o1 does not start with a number -> compare String objects as usual
			return o1.compareTo(o2);
		}
	}

	private VBox buildFileHexPane() {
		Label title = new Label("Hex Dump");
		title.setFont(Font.font("System", FontWeight.BOLD, 12));
		title.getStyleClass().add("hex-dump-title");

		hexDumpArea = monospace();
		hexDumpArea.setStyle("");
		VBox pane = new VBox(4, title, hexDumpArea);
		pane.setPadding(new Insets(4));
		VBox.setVgrow(hexDumpArea, Priority.ALWAYS);
		return pane;
	}

	private TextFlow monospace() {
		Text t = new Text("");
		t.setFont(Font.font("Monospaced", 12));
		TextFlow ta = new TextFlow(t);
		ta.setCache(true);
		ta.setCacheHint(CacheHint.SPEED);
		ta.setPrefWidth(350);
		ta.setCacheShape(true);
		return ta;
	}

	private void updateHexDump(int row, int column, Job job, String tablename, String type) {
		updateHexDump(row, column, job, tablename, type, null);
	}

	private void updateHexDump(int row, int column, Job job, String tablename, String type,
			ObservableList<String> rowData) {

		/* add missing type information for table sqlite_sequence */
		if (tablename.equals("sqlite_sequence")) {

			if (column == 5)
				type = "TEXT";
			if (column == 6)
				type = "INTEGER";
		}
		// add missing sqltypes for the master table
		if (tablename.equals("sqlite_master")) {

			type = switch (column) {
				case 8 -> "INT";
				default -> "TEXT";
			};
		}

		String t = type;
		byte[] fetchedValue = getBytesForCell(job, tablename, row, column);

		// Non-BLOB cells no longer retain their raw on-disk bytes eagerly
		// (see Auxiliary.appendValue/appendColumn) — that duplicated the
		// whole dataset in RAM and was a major source of GC pressure during
		// big imports. Derive display bytes for the hex pane lazily, on
		// demand, straight from the already-visible String cell value
		// instead. Real BLOB cells are unaffected: their exact bytes are
		// still stored eagerly (needed for image/PDF preview detection), so
		// getBytesForCell() already returned non-null for those above.
		if (fetchedValue == null && rowData != null && column >= 0 && column < rowData.size()) {
			String cellText = rowData.get(column+1);
			if (cellText != null && !cellText.isEmpty() && !cellText.startsWith("[BLOB")) {
				fetchedValue = cellText.getBytes(java.nio.charset.StandardCharsets.UTF_8);
			}
		}
		// effectively-final copy: the lambda below captures this value, and
		// it must not be reassigned after this point.
		final byte[] value = fetchedValue;

		if (value != null) {

			Platform.runLater(() -> {
				currently_selected_hex = value;
				// only write the first bytes to area (performance)
				javafx.scene.paint.Color hexTextColor = javafx.scene.paint.Color.web(
						(currentTheme == Theme.DARK) ? DARK.textArea() : LIGHT.textArea());
				int previewBytes = Limits.HEX_PREVIEW_BYTES;
				if (value.length > previewBytes) {
					Text content = new Text(HexDump.dump(value, 0, previewBytes, 0) + (value.length - previewBytes) + " bytes more... ");
					content.setFont(Font.font("Monospaced", Limits.MONO_FONT_SIZE));
					content.setFill(hexTextColor);
					hexDumpArea.getChildren().clear();
					hexDumpArea.getChildren().add(content);
				} else {
					Text content = new Text(HexDump.dump(value));
					content.setFont(Font.font("Monospaced", Limits.MONO_FONT_SIZE));
					content.setFill(hexTextColor);
					hexDumpArea.getChildren().clear();
					hexDumpArea.getChildren().add(content);
				}

				// now we have to update the badge label
				if (t.equals("TIMESTAMP")) {
					updateFormatBadge("TIMESTAMP");
					btnBinViewer.setDisable(true);
					return;
				}

				// first check the SQL-type
				if ((t.startsWith("STRING")) || (t.contains("VARCHAR")) || (t.contains("CHARACTER")) || (t.contains("TEXT") || (t.contains("NCHAR")) || (t.contains("CLOB")))) {
					currentFormat = FormatDetector.detect(value);

					switch (currentFormat) {
						case PLAINTEXT -> {
							btnBinViewer.setDisable(true);
							updateFormatBadge();
							return;
						}

						case JSON, BASE64_JSON, XML, BASE64_XML -> {
							btnBinViewer.setDisable(false);
							if(currentFormat.equals(FormatDetector.Format.UNKNOWN))
								currentFormat = FormatDetector.Format.PLAINTEXT;
							updateFormatBadge();
							return;
						}
						default -> btnBinViewer.setDisable(true);
					}

					updateFormatBadge(t);

					return;
				}
				// compressed content or an Apple typedstream (in any column type)
				if (fqlite.blob.Codecs.detect(value) != null || fqlite.blob.TypedStream.isTypedStream(value)) {
					fqlite.blob.BlobDecoder.Result dr = fqlite.blob.BlobDecoder.decode(value);
					String chain = dr.chain().isEmpty() ? "?" : dr.chain();
					formatBadge.setText(chain.toUpperCase().replace(" (NSKEYEDARCHIVER)", " (KEYED)") + (dr.error() != null ? " !" : ""));
					formatBadge.setStyle("-fx-background-color: #2f5d8a; -fx-text-fill: #ffffff; -fx-background-radius: 4; -fx-padding: 3 10 3 10;");
					formatBadge.setTooltip(new Tooltip(chain + (dr.error() != null ? "\n" + dr.error() : "")
							+ (fqlite.blob.BlobDecoder.summary(dr) != null ? "\n\n" + fqlite.blob.BlobDecoder.summary(dr) : "")));
					btnBinViewer.setDisable(false);
					return;
				}
				formatBadge.setTooltip(null);
				// video, audio, WebP/AVIF, Chromium/DPAPI-encrypted value, Core Data reference
				BinaryFormatDetector.BinaryFormat bf = BinaryFormatDetector.detect(value);
				String special = BinaryFormatDetector.label(bf);
				if (special != null) {
					formatBadge.setText(special);
					formatBadge.setStyle("-fx-background-color: #2f5d8a; -fx-text-fill: #ffffff; -fx-background-radius: 4; -fx-font-weight: bold; -fx-font-size: 11px;");
					String info = fqlite.blob.BlobInfo.describe(value, job == null ? null : job.path);
					if (info == null && (bf == BinaryFormatDetector.BinaryFormat.JSONB || bf == BinaryFormatDetector.BinaryFormat.SENDBIRD))
						info = (bf == BinaryFormatDetector.BinaryFormat.JSONB ? "SQLite binary JSON (jsonb)" : "Serialized Sendbird object (Base64, XOR)")
								+ "\nDouble-click the cell or click Analyze to see the JSON tree.";
					formatBadge.setTooltip(new Tooltip(info != null ? info : "Double-click the cell to open it."));
					btnBinViewer.setDisable(BinaryFormatDetector.isMedia(bf));
					return;
				}
				if (t.equals("BLOB")) {
					// Core Data inline value: the badge names the format of the content
					currentFormat = FormatDetector.detect(fqlite.blob.CoreData.content(value));
					switch (currentFormat) {
						case PNG, GIF, BMP, JPEG, TIFF, HEIC, PDF, GZIP, AVRO -> {
							btnBinViewer.setDisable(true);
						}
						default -> btnBinViewer.setDisable(false);
					}
					updateFormatBadge();
				} else {
					// case: simple types
					updateFormatBadge(t);
					btnBinViewer.setDisable(true);
				}


			});
		} else {
			// case: now hex value available
			Platform.runLater(() -> {
				updateFormatBadge("UNKNOWN");
				hexDumpArea.getChildren().clear();
				hexDumpText = "";
			});
		}

	}

	//	Platform.runLater(() -> {
	//		hexDumpArea.getChildren().clear();
	//		this.hexDumpText = "";
	//	});

	//}

	private void updateFormatBadge(String type) {
		record BadgeStyle(String label, String color) {
		}
		BadgeStyle bs = null;
		if (null == type) {
			bs = new BadgeStyle("UNKNOWN", "#7a3a3a");
		} else {
			if (type.contains("(")) {
				type = type.substring(0, type.indexOf("("));
			}
			bs = switch (type) {
				case "INT", "INTEGER", "INTUNSIGNED", "INTSIGNED", "LONG", "TINYINT", "SMALLINT", "MEDIUMINT", "BIGINT",
					 "UNSIGNEDBIGINT", "INT2", "INT8" -> new BadgeStyle("INT", "#1a4d9e");
				case "STRING", "TEXT", "CHARACTER", "CLOB", "VARCHAR", "VARYINGCHARACTER", "NCHAR",
					 "NATIVE CHARACTER", "NVARCHAR" -> new BadgeStyle("TEXT", "#1a6b2a");
				case "REAL", "DOUBLE", "DOUBLEPRECISION", "FLOAT" -> new BadgeStyle("REAL", "#4a1a6b");
				case "NUMERIC", "DECIMAL", "BOOLEAN", "DATE", "DATETIME" -> new BadgeStyle("REAL", "#6b3a1a");
				case "TIMESTAMP" -> new BadgeStyle("TIMESTAMP", "#1a6b2a");
				default -> new BadgeStyle("UNKNOWN", "#7a3a3a");
			};
		}

		formatBadge.setText(bs.label());
		formatBadge.setStyle(
				"-fx-background-color: " + bs.color() + ";"
				+ "-fx-text-fill: #ffffff;"
				+ "-fx-background-radius: 4;"
				+ "-fx-font-weight: bold; -fx-font-size: 11px;");
	}

	// ══════════════════════════════════════════════════════════════════════
	// UI helpers
	// ══════════════════════════════════════════════════════════════════════

	private void updateFormatBadge() {
		record BadgeStyle(String label, String color) {
		}
		BadgeStyle bs = switch (currentFormat) {
			case PLAINTEXT -> new BadgeStyle("PLAINTEXT", "#7a3a3a");
			case BMP -> new BadgeStyle("BITMAP (.bmp)", "#1a4d9e");
			case GIF -> new BadgeStyle("GIF (.gif)", "#1a6b2a");
			case PDF -> new BadgeStyle("PDF (.pdf)", "#7a4a00");
			case PNG -> new BadgeStyle("PNG (.png)", "#5a1a6a");
			case JPEG -> new BadgeStyle("JPEG (.jpg)", "#1a5a6b");
			case TIFF -> new BadgeStyle("TIFF (.tiff)", "#6b3a1a");
			case HEIC -> new BadgeStyle("HEIC (.heic)", "#4a1a6b");
			case GZIP -> new BadgeStyle("GZIP (.gz)", "#6b1a4a");
			case AVRO -> new BadgeStyle("AVRO (.avro)", "#1a6b5a");
			case PROTOBUF -> new BadgeStyle("PROTOBUF?", "#1a4d9e");
			case BPLIST -> new BadgeStyle("BPLIST?", "#1a6b2a");
			case XML -> new BadgeStyle("XML", "#7a4a00");
			case JSON -> new BadgeStyle("JSON", "#5a1a6a");
			case BSON -> new BadgeStyle("BSON?", "#1a5a6b");
			case MSGPACK -> new BadgeStyle("MSGPACK?", "#6b3a1a");
			case THRIFT_BINARY -> new BadgeStyle("THRIFT-BIN?", "#4a1a6b");
			case THRIFT_COMPACT -> new BadgeStyle("THRIFT-CMP?", "#6b1a4a");
			case FLATBUFFERS -> new BadgeStyle("FLATBUF?", "#1a6b5a");
			case JAVA_SERIAL -> new BadgeStyle("JAVA-SER", "#6b3a6b");
			case BASE64_BPLIST -> new BadgeStyle("B64→BPLIST", "#1a6b2a");
			case BASE64_XML -> new BadgeStyle("B64→XML", "#7a4a00");
			case BASE64_JSON -> new BadgeStyle("B64→JSON", "#5a1a6a");
			case BASE64_BSON -> new BadgeStyle("B64→BSON", "#1a5a6b");
			case BASE64_MSGPACK -> new BadgeStyle("B64→MSGPACK?", "#6b3a1a");
			case BASE64_THRIFT_BINARY -> new BadgeStyle("B64→THRIFT-B?", "#4a1a6b");
			case BASE64_THRIFT_COMPACT -> new BadgeStyle("B64→THRIFT-C?", "#6b1a4a");
			case BASE64_FLATBUFFERS -> new BadgeStyle("B64→FLATBUF?", "#1a6b5a");
			case BASE64_JAVA_SERIAL -> new BadgeStyle("B64→JAVA-SER", "#6b3a6b");
			case BASE64_PROTO -> new BadgeStyle("B64→PROTO?", "#1a4d9e");
			default -> new BadgeStyle("UNKNOWN", "#7a3a3a");
		};
		formatBadge.setText(bs.label());
		formatBadge.setStyle(
				"-fx-background-color: " + bs.color() + ";"
				+ "-fx-text-fill: #ffffff;"
				+ "-fx-background-radius: 4;"
				+ "-fx-font-weight: bold; -fx-font-size: 11px;");
	}


	/**
	 * Maps each table TreeItem to its original parent, populated once on first
	 * filter activation so that the restore path always has a valid parent reference.
	 * (JavaFX sets parent to null when an item is removed from a children list.)
	 */
	private final Map<TreeItem<NodeObject>, TreeItem<NodeObject>> tableParentCache = new LinkedHashMap<>();

	/**
	 * Applies or removes the "non-empty tables only" filter on the TreeView.
	 * When active, table nodes whose {@link NodeObject#hasData} is {@code false}
	 * (i.e. the table contains no records) are hidden.
	 * When deactivated, all previously hidden nodes are restored to their
	 * original parent using the cached parent reference.
	 */
	private void applyTableFilter() {

		List<TreeItem<NodeObject>> databases = TreeHelper.getFirstLevelTreeItems(tree);

		if (filterActive) {
			// Build parent cache BEFORE removing anything (JavaFX nulls parent on removal)
			for (TreeItem<NodeObject> dbNode : databases) {
				for (TreeItem<NodeObject> child : new ArrayList<>(dbNode.getChildren())) {
					NodeObject no = child.getValue();
					if (no != null && no.isTable) {
						tableParentCache.put(child, dbNode);
					} else if (no != null && !no.isTable) {
						// WAL / RollbackJournal container node
						for (TreeItem<NodeObject> tableNode : new ArrayList<>(child.getChildren())) {
							NodeObject tno = tableNode.getValue();
							if (tno != null && tno.isTable) {
								tableParentCache.put(tableNode, child);
							}
						}
					}
				}
			}

			// Remove table nodes that have no data (hasData == false)
			for (TreeItem<NodeObject> dbNode : databases) {
				dbNode.getChildren().removeIf(child -> {
					NodeObject no = child.getValue();
					return no != null && no.isTable && !no.hasData;
				});
				for (TreeItem<NodeObject> child : new ArrayList<>(dbNode.getChildren())) {
					if (child.getValue() != null && !child.getValue().isTable) {
						child.getChildren().removeIf(tableNode -> {
							NodeObject no = tableNode.getValue();
							return no != null && no.isTable && !no.hasData;
						});
					}
				}
			}

		} else {
			// Restore all previously hidden table nodes from the cache
			for (Map.Entry<TreeItem<NodeObject>, TreeItem<NodeObject>> entry : tableParentCache.entrySet()) {
				TreeItem<NodeObject> tableNode = entry.getKey();
				TreeItem<NodeObject> parent    = entry.getValue();
				if (!parent.getChildren().contains(tableNode)) {
					parent.getChildren().add(tableNode);
				}
			}
			tableParentCache.clear();
		}
		tree.refresh();
	}

	/**
	 * Determines whether this node is a database table, a rollbackjournal table
	 * or a WAL table.
	 *
	 * @return FileType
	 */
	public FileType belongsTo() {

		NodeObject no = null;

		/* Do we really have a database node currently selected? */
		TreeItem<NodeObject> node = tree.getSelectionModel().getSelectedItem();

		if (node == null || node.getValue().isRoot) {
			return null;
		} else if (null != node.getValue()) {
			no = node.getValue();
		}

		return no.type;

	}

	public TreeItem<NodeObject> getDatabaseNode() {

		TreeItem<NodeObject> node = tree.getSelectionModel().getSelectedItem();

		int level = tree.getTreeItemLevel(node);

		// case: Do we have the top level?
		if (level == 1) {
			return node;
		}
		// case: We are on the table level?
		else if (level == 2) {
			return node.getParent();
		}

		return null;
	}

	public byte[] getBytesForCell(Job job, String tablename, int row, int col) {
		ObservableList<ObservableList<byte[]>> hvalues;

		// What kind of archive file do we have (db,WAL,Journal)?
		FileType tp = belongsTo();
		switch (tp) {
			case SQLiteDB -> {
				hvalues = job.hexdumplist.get(tablename);
			}
			case WriteAheadLog -> {
				hvalues = job.wal.hexdumplist.get(tablename);
			}
			case RollbackJournalLog -> {
				hvalues = job.rol.hexdumplist.get(tablename);
			}
			default -> {
				hvalues = null;
			}
		}
		if (null == hvalues) {
			return null;
		}

		/* now we are ready to fill the hex-dump area */
		if (row < hvalues.size()) {
			ObservableList<byte[]> hrow = hvalues.get(row);
			if (col < hrow.size()) {
				byte[] value = hrow.get(col);
				return value;
			}

		}
		return null;
	}

	/**
	 * Upper bound on how many rows are sampled to determine a column's
	 * auto-sized width. Measuring every row was O(rows * columns) — each
	 * measurement allocates a JavaFX {@code Text} node and forces a CSS/font
	 * layout pass via {@code getBoundsInLocal()}, which is expensive per
	 * call. For forensic imports of large databases a table can easily have
	 * hundreds of thousands of recovered rows (live + deleted), which made
	 * this loop, run synchronously on the FX Application Thread once per
	 * column right after import, the actual cause of multi-minute UI
	 * freezes ("not responding") that looked like a hang. A bounded sample
	 * gives a visually equivalent column width in practice.
	 */
	private static final int COLUMN_RESIZE_SAMPLE_ROWS = 200;

	private void resizeColumnManually(TableColumn<?, ?> column) {
		double maxWidth = 10; // Mindestbreite

		// Header-Breite berücksichtigen
		Text headerText = new Text(column.getText());

		maxWidth = Math.max(maxWidth, headerText.getBoundsInLocal().getWidth() + 20);

		// Zellen-Inhalt messen (nur eine Stichprobe statt aller Zeilen — siehe
		// COLUMN_RESIZE_SAMPLE_ROWS)
		int rowCount = column.getTableView().getItems().size();
		int sampleSize = Math.min(rowCount, COLUMN_RESIZE_SAMPLE_ROWS);
		for (int i = 0; i < sampleSize; i++) {
			if (column.getCellData(i) == null) continue;

			String t = column.getCellData(i).toString();
			if (t.length() < 40) {
				Text cellText = new Text(t);
				maxWidth = Math.max(maxWidth, cellText.getBoundsInLocal().getWidth() + 20);
			}
		}
		column.setPrefWidth(maxWidth);
	}

	public static void selectTableCell(String dbname, String tblname, int row, int column) {

		List<TreeItem<NodeObject>> databases = TreeHelper.getFirstLevelTreeItems(tree);
		if (databases.isEmpty()) return;

		for (TreeItem<NodeObject> item : databases) {
			if (!dbname.equals(item.getValue().name)) continue;

			for (TreeItem<NodeObject> tb : item.getChildren()) {
				if (!tb.getValue().name.equals(tblname)) continue;

				Platform.runLater(() -> {
					tree.getSelectionModel().select(tb);

					FQTableView tbl = (FQTableView) tb.getValue().tablePane.getChildren().get(1);

					if (tbl.getScene() != null) {
						navigateToRow(tbl, row);
					} else {
						// Noch nicht im Scenegraph - auf Scene-Property warten
						tbl.sceneProperty().addListener(new ChangeListener<javafx.scene.Scene>() {
							@Override
							public void changed(ObservableValue<? extends javafx.scene.Scene> obs,
												javafx.scene.Scene oldScene, javafx.scene.Scene newScene) {
								if (newScene != null) {
									obs.removeListener(this);
									Platform.runLater(() -> navigateToRow(tbl, row));
								}
							}
						});
					}
				});
				return;
			}
		}
	}

	private static void navigateToRow(FQTableView tbl, int row) {

		if (tbl == null || tbl.getItems() == null) return;

		final int r = Math.max(0, row - 1);

		Platform.runLater(() -> {
			tbl.refresh();
			int scrollTarget = Math.max(0, r - 2);
			tbl.scrollTo(scrollTarget);
			PauseTransition pause = new PauseTransition(Duration.millis(200));
			pause.setOnFinished(e -> tbl.getSelectionModel().select(r));
			pause.play();
		});

	}


	public static boolean looksEncrypted(File dbFile) {
		try (var is = new java.io.FileInputStream(dbFile)) {
			byte[] header = new byte[16];
			int read = is.read(header);
			if (read < 16) return false;
			String magic = new String(header, java.nio.charset.StandardCharsets.US_ASCII);
			return !magic.startsWith("SQLite format 3");
		} catch (Exception e) {
			return false;
		}
	}


} // End of class GUI
