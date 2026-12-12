#include <clang/AST/DeclCXX.h>
#include <clang/AST/DeclTemplate.h>
#include <clang/Frontend/CompilerInstance.h>
#include <clang/Sema/Lookup.h>
#include <clang/Tooling/Tooling.h>
#include <llvm/ADT/STLExtras.h>
#include <llvm/Support/JSON.h>
#include <llvm/Support/raw_ostream.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace
{
using namespace clang;
namespace fs = std::filesystem;
namespace json = llvm::json;

constexpr std::array checked_names = {"async", "submit", "yield", "defer"};

const NamedDecl *unwrap (const NamedDecl *decl)
{
    if (const auto *shadow = dyn_cast<UsingShadowDecl> (decl))
        return unwrap (shadow->getTargetDecl ());
    if (const auto *templ = dyn_cast<TemplateDecl> (decl))
        if (const auto *target = templ->getTemplatedDecl ())
            return target;
    return decl;
}

class surface_t final : public ASTConsumer
{
  public:
    surface_t (CompilerInstance &compiler,
               fs::path include_root,
               json::Object &surface,
               bool &failed) :
        compiler_ (compiler),
        include_root_ (std::move (include_root)),
        surface_ (surface),
        failed_ (failed)
    {
    }

    void HandleTranslationUnit (ASTContext &context) override
    {
        if (compiler_.getDiagnostics ().hasErrorOccurred ())
            return;
        auto &identifiers = context.Idents;
        const auto lookup_namespace = [&] (const DeclContext *scope, const char *name) {
            return scope->lookup (&identifiers.get (name)).find_first<NamespaceDecl> ();
        };
        const auto *zlink = lookup_namespace (context.getTranslationUnitDecl (), "zlink");
        const auto *framework = zlink ? lookup_namespace (zlink, "framework") : nullptr;
        if (!framework) {
            fail ("zlink::framework", "namespace missing");
            return;
        }
        scan_namespace (framework, "zlink::framework");
        for (std::size_t index = 0; index < returns_.size (); ++index) {
            const auto [type, from] = returns_[index];
            scan_return (type, from);
        }
    }

  private:
    Sema &sema () const { return compiler_.getSema (); }

    void fail (llvm::StringRef name, llvm::StringRef reason)
    {
        llvm::errs () << "FAIL " << name << ": " << reason << '\n';
        failed_ = true;
    }

    fs::path source_path (const Decl *decl) const
    {
        const auto &sources = sema ().getSourceManager ();
        return sources.getFilename (sources.getExpansionLoc (decl->getLocation ())).str ();
    }

    bool installed (const Decl *decl) const
    {
        const auto relative = source_path (decl).lexically_relative (include_root_);
        return !relative.empty () && *relative.begin () != "..";
    }

    std::string source (const Decl *decl) const
    {
        const auto &sources = sema ().getSourceManager ();
        return source_path (decl).string () + ":"
               + std::to_string (sources.getExpansionLineNumber (decl->getLocation ()));
    }

    void scan_namespace (const NamespaceDecl *scope, const std::string &prefix)
    {
        scope = scope->getCanonicalDecl ();
        if (namespace_stack_.contains (scope) || !namespaces_.emplace (scope, prefix).second)
            return;
        namespace_stack_.insert (scope);
        for (const auto *part : scope->redecls ()) {
            for (const auto *decl : part->decls ()) {
                if (const auto *directive = dyn_cast<UsingDirectiveDecl> (decl)) {
                    if (installed (directive))
                        scan_namespace (directive->getNominatedNamespace (), prefix);
                    continue;
                }
                const auto *named = dyn_cast<NamedDecl> (decl);
                if (!named || !named->getIdentifier () || !installed (named))
                    continue;
                const auto name = named->getName ();
                const auto visible = prefix + "::" + name.str ();
                const auto *target = unwrap (named);
                if (name != "defer" && llvm::is_contained (checked_names, name)
                    && isa<ValueDecl> (target)) {
                    const std::string kind = isa<FunctionDecl> (target) ? "function" : "value";
                    fail (visible, "public namespace " + kind + " exposes a terminator at "
                                     + source (named));
                }
                if (const auto *child = dyn_cast<NamespaceDecl> (target)) {
                    if (name != "detail")
                        scan_namespace (child, visible);
                } else if (const auto *alias = dyn_cast<NamespaceAliasDecl> (target)) {
                    if (name != "detail")
                        scan_namespace (alias->getNamespace (), visible);
                } else if (const auto *function = dyn_cast<FunctionDecl> (target)) {
                    if (function->getType ()->isFunctionType ())
                        collect_return (function, visible);
                } else if (const auto *specialization =
                             dyn_cast<ClassTemplateSpecializationDecl> (target)) {
                    if (specialization->getSpecializationKind () == TSK_ExplicitSpecialization
                        || isa<ClassTemplatePartialSpecializationDecl> (specialization))
                        if (const auto *definition = specialization->getDefinition ())
                            scan_record (definition,
                                         visible + " ["
                                           + sema ()
                                               .getASTContext ()
                                               .getRecordType (specialization)
                                               .getAsString ()
                                           + "]",
                                         definition, true, visible);
                } else {
                    scan_named_type (named, target, visible);
                }
            }
        }
        namespace_stack_.erase (scope);
    }

    void scan_named_type (const NamedDecl *named,
                          const NamedDecl *target,
                          const std::string &visible,
                          bool exposed_by_name = true)
    {
        if (const auto *record = dyn_cast<CXXRecordDecl> (target)) {
            if (const auto *definition = record->getDefinition ())
                scan_record (definition, visible, named == target ? definition : named,
                             exposed_by_name);
            else if (llvm::StringRef (visible).ends_with ("_call_t"))
                fail (visible, "incomplete public call type at " + source (named));
        } else if (const auto *alias = dyn_cast<TypedefNameDecl> (target)) {
            const auto type = alias->getUnderlyingType ();
            const auto *record = resolve_record (type, named);
            if (record)
                scan_record (record, visible, named, exposed_by_name);
            else if (llvm::StringRef (visible).ends_with ("_call_t")
                     || (type->isDependentType () && !type->isTemplateTypeParmType ()
                         && !is_external_template (type))
                     || type->getAsCXXRecordDecl ())
                fail (visible, "cannot resolve public alias at " + source (named));
        }
    }

    bool is_external_template (QualType type) const
    {
        const auto *specialization = type->getAs<TemplateSpecializationType> ();
        const auto *templ =
          specialization ? specialization->getTemplateName ().getAsTemplateDecl () : nullptr;
        return templ && !installed (templ);
    }

    const CXXRecordDecl *resolve_record (QualType type, const Decl *from)
    {
        if (const auto *record = type->getAsCXXRecordDecl ()) {
            if (!record->hasDefinition () && !type->isDependentType ())
                sema ().isCompleteType (from->getLocation (), type);
            return record->getDefinition ();
        }
        if (const auto *dependent = type->getAs<DependentNameType> ()) {
            const auto *qualifier = dependent->getQualifier ()->getAsType ();
            const auto *parent =
              qualifier ? resolve_record (QualType (qualifier, 0), from) : nullptr;
            if (parent) {
                LookupResult lookup (sema (), dependent->getIdentifier (), from->getLocation (),
                                     Sema::LookupOrdinaryName);
                lookup.suppressDiagnostics ();
                sema ().LookupQualifiedName (lookup, const_cast<CXXRecordDecl *> (parent));
                if (lookup.isSingleResult ())
                    if (const auto *nested =
                          dyn_cast<CXXRecordDecl> (unwrap (lookup.getFoundDecl ())))
                        return nested->getDefinition ();
            }
        }
        if (const auto *specialization = type->getAs<TemplateSpecializationType> ()) {
            if (const auto *templ = dyn_cast_or_null<ClassTemplateDecl> (
                  specialization->getTemplateName ().getAsTemplateDecl ())) {
                // A dependent specialization with partial specializations has no
                // single surface until its arguments are known.
                llvm::SmallVector<ClassTemplatePartialSpecializationDecl *, 4> partials;
                templ->getPartialSpecializations (partials);
                if (partials.empty ())
                    return templ->getTemplatedDecl ()->getDefinition ();
            }
        }
        return nullptr;
    }

    void member_names (const CXXRecordDecl *record,
                       std::set<DeclarationName> &names,
                       std::set<const CXXRecordDecl *> &visited,
                       const std::string &visible)
    {
        if (!visited.insert (record).second)
            return;
        for (const auto *decl : record->decls ()) {
            if (const auto *named = dyn_cast<NamedDecl> (decl))
                if (named->getDeclName () && !named->isImplicit ()
                    && !isa<CXXConstructorDecl, CXXDestructorDecl> (unwrap (named)))
                    names.insert (named->getDeclName ());
        }
        for (const auto &base : record->bases ()) {
            if (const auto *definition = resolve_record (base.getType (), record))
                member_names (definition, names, visited, visible);
            else
                fail (visible, "cannot resolve base " + base.getType ().getAsString () + " at "
                                 + source (record));
        }
    }

    template <typename Inspect>
    void lookup_public_members (const CXXRecordDecl *record,
                                DeclarationName name,
                                const Decl *at,
                                const std::string &visible,
                                bool checked,
                                const Inspect &inspect,
                                bool dependent = false)
    {
        LookupResult lookup (sema (), name, at->getLocation (), Sema::LookupOrdinaryName);
        lookup.suppressDiagnostics ();
        sema ().LookupQualifiedName (lookup, const_cast<CXXRecordDecl *> (record));
        if (lookup.isAmbiguous ()) {
            if (checked)
                fail (visible,
                      "ambiguous lookup for " + name.getAsString () + " at " + source (at));
            return;
        }
        if (lookup.empty ()) {
            // Clang omits dependent bases from pattern lookup. Follow resolved
            // patterns to discover exposed types, and diagnose terminators
            // whose final lookup needs substitution.
            for (const auto &base : record->bases ())
                if (base.getType ()->isDependentType () && base.getAccessSpecifier () == AS_public)
                    if (const auto *definition = resolve_record (base.getType (), record))
                        lookup_public_members (definition, name, at, visible, checked, inspect,
                                               true);
            return;
        }
        for (auto it = lookup.begin (); it != lookup.end (); ++it)
            if (it.getAccess () == AS_public
                && (!(*it)->isImplicit () || isa<UsingShadowDecl, IndirectFieldDecl> (*it)))
                inspect (*it, dependent);
    }

    void scan_record (const CXXRecordDecl *record,
                      const std::string &visible,
                      const Decl *declaration,
                      bool named,
                      std::string filter_name = {})
    {
        if (named)
            named_records_.insert (record->getCanonicalDecl ());
        if (auto [it, inserted] = records_.emplace (visible, record); !inserted) {
            if (it->second != record)
                fail (visible, "ambiguous public type at " + source (declaration));
            return;
        }
        const bool expand_nested = record_stack_.insert (record).second;
        json::Array methods;
        std::set<DeclarationName> names;
        std::set<const CXXRecordDecl *> bases;
        member_names (record, names, bases, visible);
        for (const char *name : checked_names)
            names.insert (&sema ().getASTContext ().Idents.get (name));

        // LookupQualifiedName resolves hiding and merges access across bases.
        // The lookup result keeps the access of a public using-declaration.
        for (const auto name : names) {
            const bool checked =
              name.isIdentifier ()
              && llvm::is_contained (checked_names, name.getAsIdentifierInfo ()->getName ());
            bool exposed = false;
            lookup_public_members (
              record, name, declaration, visible, checked,
              [&] (const NamedDecl *member, bool dependent) {
                  const auto *target = unwrap (member);
                  const auto *function = dyn_cast<CXXMethodDecl> (target);
                  if (function && function->isDeleted ())
                      return;
                  if (function
                      || (checked && name.getAsIdentifierInfo ()->getName () != "defer"
                          && isa<FieldDecl, IndirectFieldDecl, VarDecl> (target))) {
                      if (checked && dependent)
                          fail (visible, "dependent base needs substitution for "
                                           + name.getAsString () + " at " + source (member));
                      exposed = true;
                      if (function)
                          collect_return (function, visible + "::" + name.getAsString ());
                  } else if ((checked && isa<UnresolvedUsingValueDecl> (target))
                             || isa<UnresolvedUsingTypenameDecl> (target)) {
                      fail (visible, "cannot resolve public using " + name.getAsString () + " at "
                                       + source (member));
                  } else if (expand_nested && name.isIdentifier ()) {
                      scan_named_type (member, target, visible + "::" + name.getAsString (), named);
                  }
              });
            if (exposed && checked)
                methods.emplace_back (name.getAsString ());
        }
        if (expand_nested)
            record_stack_.erase (record);
        surface_[visible] =
          json::Object{{"named", named},
                       {"name", filter_name.empty () ? visible : std::move (filter_name)},
                       {"source", source (declaration)},
                       {"methods", std::move (methods)}};
    }

    void collect_return (const FunctionDecl *function, const std::string &visible)
    {
        const auto type = function->getReturnType ();
        const auto *placeholder = type->getContainedAutoType ();
        if (placeholder && placeholder->getDeducedType ().isNull ()) {
            if (!undeduced_returns_.insert (function->getCanonicalDecl ()).second)
                return;
            const auto name = function->getQualifiedNameAsString ();
            // Coroutine promise hooks are called by the compiler's co_await/co_return
            // lowering, not by applications, so they are not part of the call surface.
            const auto *method = dyn_cast<CXXMethodDecl> (function);
            static const std::set<std::string> promise_hooks{
              "await_transform", "initial_suspend", "final_suspend",     "yield_value",
              "return_value",    "return_void",     "get_return_object", "unhandled_exception"};
            if (method && method->getParent ()->getName () == "promise_type"
                && promise_hooks.contains (function->getNameAsString ())) {
                llvm::errs () << "NOTE " << name << ": coroutine hook with undeduced "
                              << type.getAsString () << " at " << source (function) << '\n';
                return;
            }
            fail (visible, "cannot resolve returned type " + type.getAsString () + " at "
                             + source (function));
            return;
        }
        returns_.emplace_back (type, visible);
    }

    void scan_return (QualType type, const std::string &from)
    {
        type = type.getCanonicalType ().getUnqualifiedType ();
        if (!returned_types_.insert (type.getTypePtr ()).second)
            return;
        if (type->isPointerType () || type->isReferenceType ()) {
            scan_return (type->getPointeeType (), from);
            return;
        }
        if (const auto *array = sema ().getASTContext ().getAsArrayType (type)) {
            scan_return (array->getElementType (), from);
            return;
        }
        if (const auto *function = type->getAs<FunctionType> ()) {
            scan_return (function->getReturnType (), from);
            return;
        }

        const auto scan_arguments = [&] (llvm::ArrayRef<TemplateArgument> arguments) {
            for (const auto &arg : arguments)
                if (arg.getKind () == TemplateArgument::Type)
                    scan_return (arg.getAsType (), from);
        };
        const auto *specialization = type->getAs<TemplateSpecializationType> ();
        const auto *record = type->getAsCXXRecordDecl ();
        if (specialization)
            scan_arguments (specialization->template_arguments ());
        if (const auto *concrete = dyn_cast_or_null<ClassTemplateSpecializationDecl> (record))
            scan_arguments (concrete->getTemplateArgs ().asArray ());

        const Decl *origin = record;
        if (!origin && specialization)
            origin = specialization->getTemplateName ().getAsTemplateDecl ();
        if (!origin || !installed (origin))
            return;
        record = resolve_record (type, origin);
        if (!record) {
            if (type->isDependentType ())
                fail (from, "cannot resolve returned type " + type.getAsString () + " at "
                              + source (origin));
            return;
        }
        if (named_records_.contains (record->getCanonicalDecl ()))
            return;
        if (const auto *pattern = record->getTemplateInstantiationPattern ())
            if (named_records_.contains (pattern->getCanonicalDecl ()))
                return;
        scan_record (record, from + " returns " + type.getAsString (), record, false);
    }

    CompilerInstance &compiler_;
    fs::path include_root_;
    json::Object &surface_;
    bool &failed_;
    std::set<const NamespaceDecl *> namespace_stack_;
    std::set<std::pair<const NamespaceDecl *, std::string>> namespaces_;
    std::map<std::string, const CXXRecordDecl *> records_;
    std::set<const CXXRecordDecl *> named_records_;
    std::set<const CXXRecordDecl *> record_stack_;
    std::set<const FunctionDecl *> undeduced_returns_;
    std::set<const Type *> returned_types_;
    std::vector<std::pair<QualType, std::string>> returns_;
};

class surface_action_t final : public ASTFrontendAction
{
  public:
    surface_action_t (fs::path include_root, json::Object &surface, bool &failed) :
        include_root_ (std::move (include_root)), surface_ (surface), failed_ (failed)
    {
    }

    std::unique_ptr<ASTConsumer> CreateASTConsumer (CompilerInstance &compiler,
                                                    llvm::StringRef) override
    {
        return std::make_unique<surface_t> (compiler, include_root_, surface_, failed_);
    }

  private:
    fs::path include_root_;
    json::Object &surface_;
    bool &failed_;
};
} // namespace

int main (int argc, char **argv)
{
    if (argc < 3)
        return 1;
    const auto include_root = fs::absolute (argv[1]).lexically_normal ();
    std::vector<fs::path> headers;
    for (const auto &entry : fs::recursive_directory_iterator (include_root))
        if (entry.is_regular_file () && entry.path ().extension () == ".hpp")
            headers.push_back (entry.path ().lexically_relative (include_root));
    std::sort (headers.begin (), headers.end ());
    if (headers.empty ()) {
        llvm::errs () << "FAIL no installed Framework headers in " << include_root.string ()
                      << '\n';
        return 1;
    }
    std::string tu;
    for (const auto &header : headers)
        tu += "#include <" + header.generic_string () + ">\n";

    std::vector<std::string> args = {"-std=c++20", "-I" + include_root.string ()};
    for (int i = 3; i < argc; ++i)
        args.emplace_back ("-I" + std::string (argv[i]));
    json::Object surface;
    bool failed = false;
    const auto parsed = tooling::runToolOnCodeWithArgs (
      std::make_unique<surface_action_t> (include_root, surface, failed), tu, args,
      "terminator_inventory.cpp", argv[2]);
    if (!parsed || failed)
        return 1;
    llvm::outs () << json::Value (json::Object{{"headers", static_cast<int64_t> (headers.size ())},
                                               {"surface", std::move (surface)}})
                  << '\n';
}
