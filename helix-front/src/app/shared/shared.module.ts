import { NgModule } from '@angular/core';
import { CommonModule } from '@angular/common';
import { RouterModule } from '@angular/router';
import { FlexLayoutModule } from '@angular/flex-layout';
import { FormsModule } from '@angular/forms';

import { NgxDatatableModule } from '@swimlane/ngx-datatable';
import { NgxJsonViewerModule } from 'ngx-json-viewer';
import { AceEditorModule } from 'ng2-ace-editor';

import { MaterialModule } from './material.module';
import { HelperService } from './helper.service';
import { InputDialogComponent } from './dialog/input-dialog/input-dialog.component';
import { DetailHeaderComponent } from './detail-header/detail-header.component';
import {
  KeyValuePairDirective,
  KeyValuePairsComponent,
} from './key-value-pairs/key-value-pairs.component';
import { JsonViewerComponent } from './json-viewer/json-viewer.component';
import { AlertDialogComponent } from './dialog/alert-dialog/alert-dialog.component';
import { StateLabelComponent } from './state-label/state-label.component';
import { NodeViewerComponent } from './node-viewer/node-viewer.component';
import { InputInlineComponent } from './input-inline/input-inline.component';
import { DataTableComponent } from './data-table/data-table.component';
import { GuardrailDialogComponent } from './dialog/guardrail-dialog/guardrail-dialog.component';
import { ConfirmDialogComponent } from './dialog/confirm-dialog/confirm-dialog.component';
import { DisabledLabelComponent } from './disabled-label/disabled-label.component';
import { ListStatusComponent } from './list-status/list-status.component';
import { CommandPaletteComponent } from './command-palette/command-palette.component';
import { SearchMatchComponent } from './search-match.component';
import { ThemeToggleComponent } from './theme-toggle/theme-toggle.component';
import { ConvergencePanelComponent } from './convergence/convergence-panel.component';
import { ConvergenceService } from './convergence/convergence.service';

import { ResizableColumnsDirective } from './resizable/resizable-columns.directive';
import { BalancedGridDirective } from './balanced-grid/balanced-grid.directive';

@NgModule({
  imports: [
    CommonModule,
    RouterModule,
    MaterialModule,
    FlexLayoutModule,
    FormsModule,
    NgxDatatableModule,
    NgxJsonViewerModule,
    AceEditorModule,
  ],
  declarations: [
    InputDialogComponent,
    AlertDialogComponent,
    DetailHeaderComponent,
    KeyValuePairDirective,
    KeyValuePairsComponent,
    JsonViewerComponent,
    StateLabelComponent,
    NodeViewerComponent,
    InputInlineComponent,
    DataTableComponent,
    ConfirmDialogComponent,
    GuardrailDialogComponent,
    DisabledLabelComponent,
    ListStatusComponent,
    ThemeToggleComponent,
    CommandPaletteComponent,
    SearchMatchComponent,
    ConvergencePanelComponent,
    ResizableColumnsDirective,
    BalancedGridDirective,
  ],
  exports: [
    RouterModule,
    MaterialModule,
    FlexLayoutModule,
    FormsModule,
    NgxJsonViewerModule,
    DetailHeaderComponent,
    KeyValuePairDirective,
    KeyValuePairsComponent,
    JsonViewerComponent,
    StateLabelComponent,
    NodeViewerComponent,
    DisabledLabelComponent,
    ListStatusComponent,
    ThemeToggleComponent,
    CommandPaletteComponent,
    SearchMatchComponent,
    ConvergencePanelComponent,
    ResizableColumnsDirective,
    BalancedGridDirective,
  ],
  providers: [HelperService, ConvergenceService],
})
export class SharedModule {}
